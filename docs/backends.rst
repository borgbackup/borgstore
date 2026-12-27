Backends
========

The backend API is rather simple; one only needs to provide some very
basic operations.

``store(name, value)`` accepts a ``bytes`` or a ``memoryview`` value, see
:ref:`store-values`. Backends that can not give a ``memoryview`` to the library
they use internally create a ``bytes`` object (one copy) - this is noted below.

Existing backends are listed below; more might come in the future.

See also :doc:`store_caching` for optional Store-level caching with a secondary backend.

posixfs
-------

Use storage on a local POSIX filesystem:

- URL: ``file:///absolute/path``
- It is the caller's responsibility to convert a relative path into an absolute
  filesystem path.
- Namespaces: directories
- Values: in key-named files
- atime: supported (require fs atime support)
- mtime: supported (stamped by the filesystem's clock - for a network filesystem
  that is usually the file server's clock)
- Quota: tracks backend storage size and rejects ``store`` if quota is exceeded.

  The current usage is persisted to a hidden file in the storage directory.

  When quota tracking is enabled on a backend that already contains data,
  the server automatically scans the directories at ``open`` time (that may
  take a while if there are many files). That scan can be avoided by always
  using quotas.
- Permissions: This backend can enforce a simple, test-friendly permission system
  and raises ``PermissionDenied`` if access is not permitted by the configuration.

  You provide a mapping of names (paths) to granted permission letters. Permissions
  apply to the exact name and all of its descendants (inheritance). If a name is not
  present in the mapping, its nearest ancestor is consulted, up to the empty name
  "" (the store root). If no mapping is provided at all, all operations are allowed.

  Permission letters:

  - ``l``: allow listing object names (directory/namespace listing)
  - ``r``: allow reading objects (contents)
  - ``w``: allow writing new objects (must not already exist)
  - ``W``: allow writing objects including overwriting existing objects
  - ``D``: allow deleting objects

  Operation requirements:

  - create(): requires ``w`` or ``W`` on the store root (``wW``)
  - destroy(): requires ``D`` on the store root
  - mkdir(name): requires ``w``
  - rmdir(name): requires ``w`` or ``D`` (``wD``)
  - list(name): requires ``l``
  - info(name): requires ``l`` (``r`` also accepted)
  - load(name): requires ``r``
  - store(name, value): requires ``w`` for new objects, ``W`` for overwrites (``wW``)
  - delete(name): requires ``D``
  - move(src, dst): requires ``D`` for the source and ``w``/``W`` for the destination

  Examples:

  - Read-only store (recursively): ``permissions = {"": "lr"}``
  - No-delete, no-overwrite (but allow adding new items): ``permissions = {"": "lrw"}``
  - Hierarchical rules: only allow listing at root, allow read/write in "dir",
    but only read for "dir/file":

    ::

        permissions = {
            "": "l",
            "dir": "lrw",
            "dir/file": "r",
        }

  To use permissions with ``Store`` and ``posixfs``, pass the mapping to Store and it
  will be handed to the posixfs backend:

  ::

      from borgstore import Store
      store = Store(url="file:///abs/path", permissions={"": "lrwWD"})
      store.create()
      store.open()
      # ...
      store.close()
- drop_cache: ``PosixFS(path, drop_cache=True)`` tells the OS after loading or
  hashing a whole object that its cached contents are not needed anymore
  (``posix_fadvise`` with ``POSIX_FADV_DONTNEED``). This avoids that reading a lot
  of data once pushes more useful contents out of the OS cache.

  It is off by default and does nothing on platforms without ``posix_fadvise``.
  Loading a part of an object does not drop anything. Do not use it for a caching
  backend.

Note:

When using posixfs as a caching backend, it needs to use a filesystem with
``atime`` support for ``max_age`` and LRU-based ``size`` limits to work as
expected.

For Linux that means you must not use ``noatime`` mount option.

For Windows / NTFS, atime is disabled by default and you need:

::

    fsutil behavior set DisableLastAccess 0   # re-enable (requires admin, reboot)

sftp
----

Use storage on an SFTP server:

- URL: ``sftp://user@server:port/relative/path`` (strongly recommended)

  For users' and admins' convenience, the mapping of the URL path to the server filesystem path
  depends on the server configuration (home directory, sshd/sftpd config, ...).
  Usually the path is relative to the user's home directory.
- URL: ``sftp://user@server:port//absolute/path``

  As this uses an absolute path, some things become more difficult:

  - A user's configuration might break if a server admin moves a user's home to a new location.
  - Users must know the full absolute path of the space they are permitted to use.
- Namespaces: directories
- Values: in key-named files
- store: a ``memoryview`` value is copied into a ``bytes`` object first, because
  paramiko does not accept a ``memoryview``.
- atime / mtime: supported (stamped by the SFTP server's filesystem)
- hash: computed client-side (the item content is downloaded).

rclone
------

Use storage on any of the many cloud providers `rclone <https://rclone.org/>`_ supports:

- URL: ``rclone:remote:path`` — we just prefix "rclone:" and pass everything to the right
  of that to rclone; see: https://rclone.org/docs/#syntax-of-remote-paths
- The implementation primarily depends on the specific remote.
- The rclone binary path can be set via the environment variable ``RCLONE_BINARY`` (default: "rclone").
- Debugging of HTTP requests/responses can be enabled by setting ``BORGSTORE_RCLONE_DEBUG=1``.
- atime / mtime: not supported (always 0). rclone's ModTime is the client-side mtime
  preserved across upload, not a timestamp stamped by the storage side.


s3
--

Use storage on an S3-compliant cloud service:

- URL: ``(s3|b2):[profile|(access_key_id:access_key_secret)@][(http|https)://hostname[:port]]/bucket/path``

  The underlying backend is based on ``boto3``, so all standard boto3 authentication methods are supported:

  - provide a named profile (from your boto3 config),
  - include access key ID and secret in the URL,
  - or use default credentials (e.g., environment variables, IAM roles, etc.).

  See the `boto3 credentials documentation <https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html>`_ for more details.

  If you're connecting to **AWS S3**, the ``[(http|https)://hostname[:port]]`` part is optional.
  Bucket and path are always required.

  .. note::

     There is a known issue with some S3-compatible services (e.g., **Backblaze B2**).
     If you encounter problems, try using ``b2:`` instead of ``s3:`` in the URL.

- Namespaces: directories
- Values: in key-named files
- store: a ``memoryview`` value is copied into a ``bytes`` object first, because
  boto3 does not accept a ``memoryview``.
- atime: not supported (always 0).
- mtime: supported (``LastModified``, stamped by the S3 service).


REST (http/https)
-----------------

Use a storage backend running inside a BorgStore REST server process:

- URL: ``http[s]://[user:password@]host:port/path`` (REST via TCP)
- URL: ``rest://[user@]host[:port]/path`` (REST via stdio via ssh)
- URL: ``rest:///path`` (REST via local stdio, e.g. for testing)

- Namespaces: depends on backend used by the server
- Values: depends on backend used by the server
- Authentication: Optional Basic Auth is supported.
- hash: runs the hexdigest computation server-side. Using algorithm "blake3" requires
  the optional ``blake3`` package to be installed **on the server**.
- gather: runs server-side, all ranges are read with one roundtrip.
- defrag: runs the defragmentation helper server-side.
- atime / mtime: supported (if backend used by server supports it). mtime is stamped
  by the server side (the store operation executes there).
