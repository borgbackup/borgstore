"""
Generic tests for the backend implementations.
"""

import array
import errno
import hashlib
import json
import os
import sys
import time
from pathlib import Path
import stat

import pytest
import tempfile

from . import key, list_names

try:
    import requests
except ImportError:
    requests = None

try:
    from blake3 import blake3
except ImportError:
    blake3 = None

blake3_is_available = blake3 is not None

from borgstore.backends._base import ItemInfo
from borgstore.backends.errors import (
    BackendAlreadyExists,
    BackendDoesNotExist,
    BackendError,
    BackendMustBeOpen,
    BackendMustNotBeOpen,
    ObjectNotFound,
    ReadRangeError,
)
from borgstore.backends.posixfs import PosixFS, get_file_backend
from borgstore.backends.sftp import Sftp, get_sftp_backend
from borgstore.backends.rclone import Rclone, get_rclone_backend
from borgstore.backends.s3 import S3, boto3, get_s3_backend
from borgstore.backends.rest import REST, get_rest_backend
from borgstore.constants import ROOTNS

is_win32 = sys.platform == "win32"


def get_posixfs_test_backend(tmp_path):
    be = PosixFS(tmp_path / "store")
    return be


@pytest.fixture()
def posixfs_backend_created(tmp_path):
    be = get_posixfs_test_backend(tmp_path)
    be.create()
    try:
        yield be
    finally:
        be.destroy()


def get_sftp_test_backend():
    # export BORGSTORE_TEST_SFTP_URL="sftp://user@host:port/borgstore/temp-store"
    # please note that the path is relative, usually to the user's home directory on the server.
    # giving an absolute path: "sftp://user@host:port//home/user/borgstore/temp-store"
    # needs an authorized key loaded into the ssh agent. pytest works, tox doesn't.
    url = os.environ.get("BORGSTORE_TEST_SFTP_URL")
    if url:
        be = get_sftp_backend(url)
        return be


def check_sftp_available():
    """In some test environments, get_sftp_backend() does not result in a working SFTP backend."""
    try:
        be = get_sftp_test_backend()
        be.create()  # first sftp activity happens here
    except Exception:
        return False  # use "raise" here for debugging sftp store issues
    else:
        be.destroy()
        return True


def get_rclone_test_backend():
    # To use a specific RCLONE backend
    # export BORGSTORE_TEST_RCLONE_URL="rclone:remote:path"
    # otherwise this will run an rclone backend in a temporary directory on local disk
    url = os.environ.get("BORGSTORE_TEST_RCLONE_URL")
    if not url:
        tempdir = tempfile.mkdtemp()
        # remove the temporary directory since we need to start without it
        os.rmdir(tempdir)
        url = f"rclone:{tempdir}"
    return get_rclone_backend(url)


def check_rclone_available():
    """In some test environments, get_rclone_backend() does not result in a working rclone backend."""
    try:
        be = get_rclone_test_backend()
        be.create()  # first rclone activity happens here
    except Exception as e:
        print(f"Rclone backend create failed {repr(e)}")
        return False  # use "raise" here for debugging rclone store issues
    else:
        be.destroy()
        return True


def get_s3_test_backend():
    # export BORGSTORE_TEST_S3_URL="s3:[profile|(access_key_id:access_key_secret)@][schema://hostname[:port]]/bucket/path"
    # export BORGSTORE_TEST_S3_URL="s3:/test/path"
    # export BORGSTORE_TEST_S3_URL="s3:test@http://172.28.52.116:9000/test/path"
    # export BORGSTORE_TEST_S3_URL="s3:test:testtest@http://172.28.52.116:9000/test/path"
    # export BORGSTORE_TEST_S3_URL="b2:test:testtest@https://s3.us-east-005.backblazeb2.com/test/path"
    url = os.environ.get("BORGSTORE_TEST_S3_URL")
    if not url:
        return None
    return get_s3_backend(url)


def check_s3_available():
    """In some test environments, get_s3_backend() does not result in a working S3 backend."""
    try:
        be = get_s3_test_backend()
        be.create()  # first s3 activity happens here
    except Exception as e:
        print(f"S3 backend create failed {repr(e)}")
        return False  # use "raise" here for debugging s3 store issues
    else:
        be.destroy()
        return True


def get_rest1_test_backend():
    # export BORGSTORE_TEST_REST1_URL="http://user:pass@host/repos/repo1/"
    # Used for testing the nginx reverse proxy → borgstore REST server path.
    url = os.environ.get("BORGSTORE_TEST_REST1_URL")
    if not url:
        return None
    return get_rest_backend(url)


def check_rest1_available():
    """Check whether the nginx-proxied REST backend 1 is reachable."""
    try:
        be = get_rest1_test_backend()
        if be is None:
            return False
        be.create()
    except Exception as e:
        print(f"REST1 backend create failed {repr(e)}")
        return False
    else:
        be.destroy()
        return True


def get_rest2_test_backend():
    # export BORGSTORE_TEST_REST2_URL="http://user:pass@host/repos/repo2/"
    # Used for testing the nginx reverse proxy → borgstore REST server path.
    url = os.environ.get("BORGSTORE_TEST_REST2_URL")
    if not url:
        return None
    return get_rest_backend(url)


def check_rest2_available():
    """Check whether the nginx-proxied REST backend 2 is reachable."""
    try:
        be = get_rest2_test_backend()
        if be is None:
            return False
        be.create()
    except Exception as e:
        print(f"REST2 backend create failed {repr(e)}")
        return False
    else:
        be.destroy()
        return True


sftp_is_available = check_sftp_available()
rclone_is_available = requests is not None and check_rclone_available()
s3_is_available = check_s3_available()
rest_is_available = requests is not None
rest1_is_available = rest_is_available and check_rest1_available()
rest2_is_available = rest_is_available and check_rest2_available()


@pytest.fixture(scope="function")
def sftp_backend_created():
    be = get_sftp_test_backend()
    be.create()
    try:
        yield be
    finally:
        be.destroy()


@pytest.fixture(scope="function")
def rclone_backend_created():
    be = get_rclone_test_backend()
    be.create()
    try:
        yield be
    finally:
        be.destroy()


@pytest.fixture(scope="function")
def s3_backend_created():
    be = get_s3_test_backend()
    be.create()
    try:
        yield be
    finally:
        be.destroy()


@pytest.fixture(scope="function")
def rest1_backend_created():
    be = get_rest1_test_backend()
    be.create()
    try:
        yield be
    finally:
        be.destroy()


@pytest.fixture(scope="function")
def rest2_backend_created():
    be = get_rest2_test_backend()
    be.create()
    try:
        yield be
    finally:
        be.destroy()


@pytest.fixture(scope="function")
def rest_backend_created(tmp_path):
    from .test_server_rest import start_server

    backend_url = tmp_path.as_uri()
    address, port = "127.0.0.1", 0
    username, password = "testuser", "testpassword"

    server, thread = start_server(backend_url, address, port, username, password)
    # wait a bit for the server to be ready
    time.sleep(0.1)

    host, assigned_port = server.server_address
    backend = get_rest_backend(f"http://{username}:{password}@{host}:{assigned_port}/")
    backend.create()
    try:
        yield backend
    finally:
        backend.destroy()
        server.shutdown()
        server.server_close()


def pytest_generate_tests(metafunc):
    # Generates tests for misc. storages
    if "tested_backends" in metafunc.fixturenames:
        tested_backends = ["posixfs_backend_created"]
        if rest_is_available:
            tested_backends += ["rest_backend_created"]
        if rest1_is_available:
            tested_backends += ["rest1_backend_created"]
        if rest2_is_available:
            tested_backends += ["rest2_backend_created"]
        if sftp_is_available:
            tested_backends += ["sftp_backend_created"]
        if rclone_is_available:
            tested_backends += ["rclone_backend_created"]
        if s3_is_available:
            tested_backends += ["s3_backend_created"]
        metafunc.parametrize("tested_backends", tested_backends)


def get_backend_from_fixture(tested_backends, request):
    # returns the backend object from the fixture for tests that run on misc. backends
    return request.getfixturevalue(tested_backends)


POSIX_ABS_TESTCASES = [("file:///absolute/path", "/absolute/path"), ("file:///absolute/my%20path", "/absolute/my path")]
WINDOWS_ABS_TESTCASES = [
    ("file:///C:/absolute/path", "C:/absolute/path"),
    ("file:///C:/absolute/my%20path", "C:/absolute/my path"),
]


@pytest.mark.parametrize("url,path", WINDOWS_ABS_TESTCASES if os.name == "nt" else POSIX_ABS_TESTCASES)
def test_file_url(url, path):
    backend = get_file_backend(url)
    assert isinstance(backend, PosixFS)
    assert backend.base_path == Path(path).absolute()


@pytest.mark.parametrize(
    "url",
    [
        # file://hostname/path is the generic pattern for file urls.
        # posixfs does not support non-local fs file urls (with a non-empty hostname part).
        # also, there is no such thing as a relative path local fs file url, #23:
        # - "relative" would be the hostname here, not a part of a relative path,
        #   but we do not support non-empty hostnames (== remote fs) in posixfs.
        # - "path" would be a network fs share name here, not a part of a relative path,
        #   this is also not supported in posixfs.
        "file://relative/path",  # invalid "relative path" URL
        "file://hostname/share",  # unsupported remote fs URL
    ],
)
def test_invalid_or_remote_file_url(url):
    backend = get_file_backend(url)
    # the url is not recognized by the posixfs backend.
    # this behaviour keeps the option open that we could have another backend that
    # can deal with non-local fs file urls.
    assert backend is None


@pytest.mark.skipif(not sftp_is_available, reason="SFTP is not available")
@pytest.mark.parametrize(
    "url,username,hostname,port,path",
    [
        ("sftp://username@hostname:2222/rel/path", "username", "hostname", 2222, "rel/path"),
        ("sftp://username@hostname/rel/path", "username", "hostname", 0, "rel/path"),
        ("sftp://hostname/rel/path", None, "hostname", 0, "rel/path"),
        ("sftp://username@hostname:2222//abs/path", "username", "hostname", 2222, "/abs/path"),
        ("sftp://username@hostname//abs/path", "username", "hostname", 0, "/abs/path"),
        ("sftp://hostname//abs/path", None, "hostname", 0, "/abs/path"),
        ("sftp://username@hostname/rel/my%20path", "username", "hostname", 0, "rel/my path"),
        ("sftp://username@hostname//abs/my%20path", "username", "hostname", 0, "/abs/my path"),
    ],
)
def test_sftp_url(url, username, hostname, port, path):
    backend = get_sftp_backend(url)
    assert isinstance(backend, Sftp)
    assert backend.username == username
    assert backend.hostname == hostname
    assert backend.port == port  # note: 0 means "not given" (and will usually mean 22 in the end)
    assert backend.base_path == path


@pytest.mark.skipif(not rest_is_available, reason="REST is not available (requests missing)")
@pytest.mark.parametrize(
    "url,base_url,username,password",
    [
        ("http://username:password@hostname:2222/", "http://hostname:2222/", "username", "password"),
        ("https://username:password@hostname/", "https://hostname/", "username", "password"),
        ("http://hostname/", "http://hostname/", None, None),
        ("https://hostname:8443/", "https://hostname:8443/", None, None),
        ("http://user%20name:pass%20word@hostname/", "http://hostname/", "user name", "pass word"),
    ],
)
def test_rest_url(url, base_url, username, password):
    backend = get_rest_backend(url)
    assert isinstance(backend, REST)
    assert backend.base_url == base_url.rstrip("/")
    if username is not None:
        assert backend.auth.username == username
        assert backend.auth.password == password
    else:
        assert backend.auth is None


@pytest.mark.skipif(not rest_is_available, reason="REST is not available (requests missing)")
def test_rest_stdio_backend(tmp_path):
    backend_url = f"rest:///{tmp_path}"  # empty host == no ssh
    backend = get_rest_backend(backend_url)
    assert isinstance(backend, REST)

    backend.create()
    backend.open()
    try:
        backend.store("item1", b"stdio-backend-data")
        assert backend.load("item1") == b"stdio-backend-data"

        items = [item.name for item in backend.list(ROOTNS)]
        assert "item1" in items

        backend.delete("item1")
        with pytest.raises(ObjectNotFound):
            backend.load("item1")
    finally:
        backend.close()
        backend.destroy()


@pytest.mark.parametrize(
    "url,bucket,path", [("s3:/bucket/path", "bucket", "path"), ("s3:/bucket/my%20path", "bucket", "my path")]
)
def test_s3_url(url, bucket, path):
    from unittest.mock import patch, MagicMock

    with patch("borgstore.backends.s3.boto3", MagicMock()):
        backend = get_s3_backend(url)
    assert isinstance(backend, S3)
    assert backend.bucket == bucket
    assert backend.base_path == path + "/"


@pytest.mark.parametrize(
    "url,endpoint_url",
    [
        ("s3:/bucket/path", None),
        ("s3:keyid:secret@http://host:9000/bucket/path", "http://host:9000"),
        ("s3:profile@https://host/bucket/path", "https://host"),
    ],
)
def test_s3_url_endpoint(url, endpoint_url):
    from unittest.mock import patch, MagicMock

    with patch("borgstore.backends.s3.boto3", MagicMock()) as boto3_mock:
        get_s3_backend(url)
    client = boto3_mock.Session.return_value.client
    client.assert_called_once()
    assert client.call_args.kwargs["endpoint_url"] == endpoint_url


@pytest.mark.parametrize(
    "url",
    [
        "s3:keyid:secret@ftp://host/bucket/path",  # only http and https are valid endpoint schemes
        "s3:keyid:sec@ret@https://host/bucket/path",  # "ret@https" is no valid endpoint scheme
    ],
)
def test_s3_url_invalid_endpoint_scheme(url):
    from unittest.mock import patch, MagicMock

    with patch("borgstore.backends.s3.boto3", MagicMock()):
        assert get_s3_backend(url) is None


def test_flat(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        k0, v0 = key(0), b"value0"
        k1, v1 = key(1), b"value1"
        k2 = key(2)
        k42 = key(42)

        assert sorted(backend.list(ROOTNS)) == []

        backend.store(k0, v0)
        i0 = backend.info(k0)
        assert i0.exists
        assert i0.size == len(v0)
        assert not i0.directory
        assert backend.load(k0) == v0
        assert list_names(backend, ROOTNS) == [k0]

        backend.store(k1, v1)
        assert backend.info(k1).exists
        assert backend.load(k1) == v1
        assert list_names(backend, ROOTNS) == sorted([k0, k1])

        backend.delete(k0)
        assert not backend.info(k0).exists
        assert list_names(backend, ROOTNS) == [k1]

        backend.move(k1, k2)
        assert not backend.info(k1).exists
        assert backend.info(k2).exists
        assert list_names(backend, ROOTNS) == [k2]

        backend.delete(k2)
        assert not backend.info(k2).exists
        assert list_names(backend, ROOTNS) == []

        assert not backend.info(k42).exists

        with pytest.raises(ObjectNotFound):
            backend.load(k42)

        with pytest.raises(ObjectNotFound):
            backend.delete(k42)


def test_namespaced(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        k0, v0, ns0 = key(0), b"value0", "data"
        k1, v1, ns1 = key(1), b"value1", "meta"
        k2 = key(2)
        k42, ns42 = key(42), "ns42"

        assert sorted(backend.list(ROOTNS)) == []

        backend.mkdir(ns0)
        backend.store(ns0 + "/" + k0, v0)
        assert backend.info(ns0 + "/" + k0).exists
        assert not backend.info(ns1 + "/" + k0).exists
        assert backend.load(ns0 + "/" + k0) == v0
        assert list_names(backend, ns0) == [k0]

        ins0 = backend.info(ns0)
        assert ins0.exists
        assert ins0.directory

        backend.mkdir(ns1)
        backend.store(ns1 + "/" + k1, v1)
        assert backend.info(ns1 + "/" + k1).exists
        assert not backend.info(ns0 + "/" + k1).exists
        assert backend.load(ns1 + "/" + k1) == v1
        assert list_names(backend, ns1) == [k1]

        backend.delete(ns0 + "/" + k0)
        assert not backend.info(ns0 + "/" + k0).exists
        assert list_names(backend, ns0) == []

        backend.move(ns1 + "/" + k1, ns1 + "/" + k2)
        assert not backend.info(ns1 + "/" + k1).exists
        assert backend.info(ns1 + "/" + k2).exists
        assert list_names(backend, ns1) == [k2]

        backend.delete(ns1 + "/" + k2)
        assert not backend.info(ns1 + "/" + k2).exists
        assert list_names(backend, ns1) == []

        assert list_names(backend, ROOTNS) == ["data", "meta"]

        assert not backend.info(ns0 + "/" + k42).exists

        with pytest.raises(ObjectNotFound):
            backend.load(ns0 + "/" + k42)

        with pytest.raises(ObjectNotFound):
            backend.delete(ns0 + "/" + k42)

        assert not backend.info(ns42 + "/" + k42).exists

        with pytest.raises(ObjectNotFound):
            backend.load(ns42 + "/" + k42)

        with pytest.raises(ObjectNotFound):
            backend.delete(ns42 + "/" + k42)

        backend.rmdir(ns0)
        backend.rmdir(ns1)
        assert list_names(backend, ROOTNS) == []


def test_invalid_name(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        with pytest.raises(ValueError):
            backend.info("/etc/passwd")  # absolute path is invalid

        with pytest.raises(ValueError):
            backend.info("../etc/passwd")  # ../ in path is invalid

        with pytest.raises(ValueError):
            backend.info("foo/../etc/passwd")  # ../ in path is invalid


def test_list(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        k0, v0 = key(0), b"value0"
        k1, v1 = key(1), b"value1"
        backend.store(k0, v0)
        backend.store(k1, v1)
        backend.mkdir("dir")
        items = list(backend.list(ROOTNS))
        assert len(items) == 3
        matching_k0 = [item for item in items if item.name == k0]
        matching_k1 = [item for item in items if item.name == k1]
        assert len(matching_k0) == 1
        assert len(matching_k1) == 1
        assert matching_k0[0].exists and not matching_k0[0].directory and matching_k0[0].size == len(v0)
        assert matching_k1[0].exists and not matching_k1[0].directory and matching_k1[0].size == len(v1)
        assert matching_k0[0].atime >= 0
        assert matching_k1[0].atime >= 0
        # mtime is 0 for backends that can not provide a storage-side timestamp (e.g. rclone)
        assert matching_k0[0].mtime >= 0
        assert matching_k1[0].mtime >= 0
        # for "dir", we do not know what size the backend has returned.
        # that is rather OS / fs / backend specific.
        matching_items = [item for item in items if item.name == "dir"]
        assert len(matching_items) == 1
        dir_item = matching_items[0]
        assert dir_item.exists
        assert dir_item.directory
        assert dir_item.atime >= 0

        items = list(backend.list("dir"))
        assert items == []

        with pytest.raises(ObjectNotFound):
            list(backend.list("nonexistent"))


@pytest.mark.parametrize("exp", range(9))
def test_scalability_size(tested_backends, exp, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        size = 10**exp
        key, value = "key", bytes(size)
        backend.store(key, value)
        assert backend.load(key) == value


def test_store_memoryview(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        # a memoryview of a slice of a bigger buffer (that's what callers use to avoid copies)
        buffer = bytearray(b"0123456789" * 10)
        value = memoryview(buffer)[10:30]
        backend.store("key", value)
        assert backend.load("key") == bytes(value)

        # a memoryview with itemsize > 1: we store the bytes it consists of
        array_value = array.array("I", range(16))  # itemsize 4
        backend.store("key_array", memoryview(array_value))
        assert backend.load("key_array") == array_value.tobytes()

        # empty memoryview
        backend.store("key_empty", memoryview(b""))
        assert backend.load("key_empty") == b""

        # a non-contiguous memoryview can not be stored (we would have to copy it first)
        with pytest.raises(ValueError, match="C-contiguous"):
            backend.store("key_invalid", memoryview(buffer)[::2])


def test_sftp_store_memoryview_gives_bytes_to_paramiko():
    # paramiko can not deal with a memoryview, so the sftp backend must convert it.
    written = []

    class FakeFile:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def set_pipelined(self, pipelined):
            pass

        def write(self, data):
            written.append(data)

    class FakeClient:
        def open(self, name, mode):
            return FakeFile()

        def posix_rename(self, curr_name, new_name):
            pass

    backend = Sftp(hostname="localhost", path="/some/path")
    backend.opened = True
    backend.client = FakeClient()
    buffer = bytearray(b"0123456789" * 10)
    backend.store("key", memoryview(buffer)[10:30])
    assert written == [b"0123456789" * 2]
    assert type(written[0]) is bytes


@pytest.mark.parametrize("fail_in", ["write", "close"], ids=["fails-in-write", "fails-at-close"])
def test_sftp_store_failed_write_removes_tmpfile(fail_in):
    # if writing the temp file fails (e.g. server disk full), the partial temp file must be
    # removed so it does not linger on the server (invisible to .list, but occupying space).
    opened_names = []
    unlinked = []

    class FakeFile:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            if fail_in == "close":  # a pipelined write error surfaces when the file is closed
                raise OSError(errno.ENOSPC, "No space left on device")
            return False

        def set_pipelined(self, pipelined):
            pass

        def write(self, data):
            if fail_in == "write":
                raise OSError(errno.ENOSPC, "No space left on device")

    class FakeClient:
        def open(self, name, mode):
            opened_names.append(name)
            return FakeFile()

        def posix_rename(self, curr_name, new_name):
            raise AssertionError("rename must not happen when the write failed")

        def unlink(self, name):
            unlinked.append(name)

    backend = Sftp(hostname="localhost", path="/some/path")
    backend.opened = True
    backend.client = FakeClient()
    with pytest.raises(OSError) as exc_info:
        backend.store("dir/key", b"x" * 100)
    assert exc_info.value.errno == errno.ENOSPC
    # the (partial) temp file the store opened must have been unlinked:
    assert len(opened_names) == 1
    assert unlinked == opened_names


def test_sftp_store_failed_rename_removes_tmpfile():
    # if the rename to the final name fails, the temp file must be removed, too.
    unlinked = []

    class FakeFile:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def set_pipelined(self, pipelined):
            pass

        def write(self, data):
            pass

    class FakeClient:
        def open(self, name, mode):
            self.tmp_name = name
            return FakeFile()

        def posix_rename(self, curr_name, new_name):
            raise OSError(errno.EIO, "I/O error")

        def unlink(self, name):
            unlinked.append(name)

    backend = Sftp(hostname="localhost", path="/some/path")
    backend.opened = True
    backend.client = FakeClient()
    with pytest.raises(OSError) as exc_info:
        backend.store("key", b"data")
    assert exc_info.value.errno == errno.EIO
    assert unlinked == [backend.client.tmp_name]


def test_sftp_store_failed_write_keeps_original_error_if_cleanup_fails():
    # cleanup of the temp file is best effort: if the unlink itself fails, the original write
    # error must still propagate (not be masked by the cleanup error).
    class FakeFile:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def set_pipelined(self, pipelined):
            pass

        def write(self, data):
            raise OSError(errno.ENOSPC, "No space left on device")

    class FakeClient:
        def open(self, name, mode):
            return FakeFile()

        def posix_rename(self, curr_name, new_name):
            pass

        def unlink(self, name):
            raise OSError(errno.EIO, "unlink also fails")

    backend = Sftp(hostname="localhost", path="/some/path")
    backend.opened = True
    backend.client = FakeClient()
    with pytest.raises(OSError) as exc_info:
        backend.store("key", b"data")
    assert exc_info.value.errno == errno.ENOSPC  # the original error, not the cleanup's EIO


@pytest.mark.skipif(boto3 is None, reason="boto3 is not installed")
def test_s3_store_memoryview_gives_bytes_to_boto3():
    # boto3 rejects a memoryview Body (parameter validation), so the s3 backend must convert it.
    put_objects = []

    class FakeS3:
        def put_object(self, **kwargs):
            put_objects.append(kwargs)

    backend = S3(bucket="bucket", path="/path", is_b2=False)
    backend.opened = True
    backend.s3 = FakeS3()
    buffer = bytearray(b"0123456789" * 10)
    backend.store("key", memoryview(buffer)[10:30])
    assert put_objects[0]["Body"] == b"0123456789" * 2
    assert type(put_objects[0]["Body"]) is bytes


@pytest.mark.skipif(boto3 is None, reason="boto3 is not installed")
@pytest.mark.parametrize("fail_in", ["head_object", "delete_object"])
def test_s3_delete_raises_backend_error_on_non_404(fail_in):
    from botocore.exceptions import ClientError as BotoClientError

    class FakeExceptions:
        class NoSuchKey(Exception):
            pass

        ClientError = BotoClientError

    class FakeS3:
        exceptions = FakeExceptions

        def head_object(self, **kwargs):
            if fail_in == "head_object":
                raise BotoClientError({"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadObject")
            return {"ContentLength": 5}

        def delete_object(self, **kwargs):
            if fail_in == "delete_object":
                raise BotoClientError({"Error": {"Code": "403", "Message": "Forbidden"}}, "DeleteObject")

    backend = S3(bucket="bucket", path="/path", is_b2=False)
    backend.opened = True
    backend.s3 = FakeS3()
    with pytest.raises(BackendError, match="S3 error:.*403"):
        backend.delete("key")


@pytest.mark.skipif(boto3 is None, reason="boto3 is not installed")
def test_s3_delete_raises_object_not_found_on_404():
    from botocore.exceptions import ClientError as BotoClientError

    class FakeExceptions:
        class NoSuchKey(Exception):
            pass

        ClientError = BotoClientError

    class FakeS3:
        exceptions = FakeExceptions

        def head_object(self, **kwargs):
            raise BotoClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")

        def delete_object(self, **kwargs):
            raise AssertionError("delete_object must not be called when head_object returns 404")

    backend = S3(bucket="bucket", path="/path", is_b2=False)
    backend.opened = True
    backend.s3 = FakeS3()
    with pytest.raises(ObjectNotFound):
        backend.delete("key")


def test_load_partial(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        backend.store("key", b"0123456789")
        assert backend.load("key") == b"0123456789"
        assert backend.load("key", size=3) == b"012"
        assert backend.load("key", offset=5) == b"56789"
        assert backend.load("key", offset=4, size=4) == b"4567"
        assert backend.load("key", offset=-3) == b"789"
        assert backend.load("key", offset=-4, size=2) == b"67"

        # test tail loading optimization (-offset - size <= 1024)
        # offset=-10, size=9 -> -offset - size = 1 <= 1024 -> optimized
        assert backend.load("key", offset=-10, size=9) == b"012345678"
        # offset=-10, size=1 -> -offset - size = 9 <= 1024 -> optimized
        assert backend.load("key", offset=-10, size=1) == b"0"
        # offset=-2000, size=1000 -> -offset - size = 1000 <= 1024 -> optimized
        backend.store("large", b"x" * 2000)
        assert backend.load("large", offset=-2000, size=1000) == b"x" * 1000
        # offset=-3000, size=1000 -> -offset - size = 2000 > 1024 -> NOT optimized
        backend.store("huge", b"y" * 3000)
        assert backend.load("huge", offset=-3000, size=1000) == b"y" * 1000


def test_already_exists(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    with backend as _backend:
        _backend.store("key", b"value")  # make the backend "not empty"
    # the backend must reject (re-)creation if there is already something at that place:
    with pytest.raises(BackendAlreadyExists):
        backend.create()


def test_does_not_exist(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    # the backend is already created, but we do not want this here:
    backend.destroy()
    # now the backend does not exist anymore, trying to destroy it again errors:
    with pytest.raises(BackendDoesNotExist):
        backend.destroy()
    # create the backend again, so the context manager can happily destroy it:
    backend.create()


@pytest.mark.skipif(is_win32, reason="test does not support windows")
def test_posixfs_existing_base_path_parent_readonly(tmp_path):
    parent = tmp_path / "parent"
    parent.mkdir()
    base_path = parent / "base_path"
    base_path.mkdir()

    # Make parent read-only (so base_path cannot be removed).
    mode = parent.stat().st_mode
    parent.chmod(mode & ~stat.S_IWUSR)

    try:
        backend = PosixFS(path=os.fspath(base_path))
        # posixfs.create shall create fine using the already existing base path.
        backend.create()

        with backend:
            backend.store("test", b"data")

        # posixfs.destroy must not raise an exception for the base path.
        # It should delete "test" (if possible), but it might fail to delete base_path itself.
        # Our implementation in posixfs.py should handle this.
        backend.destroy()

        # Verify that base_path still exists because the parent was read-only.
        assert base_path.exists()
        # "test" inside base_path should have been removed by rmtree.
        assert not (base_path / "test").exists()

    finally:
        # Cleanup: restore permissions to allow tmp_path cleanup
        parent.chmod(mode)


def test_must_be_open(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    with pytest.raises(BackendMustBeOpen):
        list(backend.list("dir"))
    with pytest.raises(BackendMustBeOpen):
        backend.mkdir("dir")
    with pytest.raises(BackendMustBeOpen):
        backend.rmdir("dir")
    with pytest.raises(BackendMustBeOpen):
        backend.store("key", b"value")
    with pytest.raises(BackendMustBeOpen):
        backend.load("key")
    with pytest.raises(BackendMustBeOpen):
        backend.info("key")
    with pytest.raises(BackendMustBeOpen):
        backend.move("key", "otherkey")
    with pytest.raises(BackendMustBeOpen):
        backend.close()


def test_must_not_be_open(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    backend.open()
    with pytest.raises(BackendMustNotBeOpen):
        backend.open()
    with pytest.raises(BackendMustNotBeOpen):
        backend.create()
    with pytest.raises(BackendMustNotBeOpen):
        backend.destroy()
    backend.close()  # needed for test teardown to succeed


def test_missing_nesting_dir_store(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        # for the unit tests to be fast, sftp and posixfs backends are created with
        # .precreate_dirs = False, so we do not have precreated nesting dirs.
        #
        # test so the code does not expect pre-created dirs, .store should do mkdir and write and succeed:
        assert not backend.precreate_dirs
        backend.store("namespace1/nest1/key1", b"value1")
        # test so the code expects pre-created dirs (but we do not have them!) and
        # initially does not do the mkdir. then it retries, does mkdir and write and succeeds:
        backend.precreate_dirs = True
        backend.store("namespace2/nest2/key2", b"value2")


def test_missing_nesting_dir_move(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        # similar as previous test for .store, but this tests .move method.
        # test so the code does not expect pre-created dirs, .move should do mkdir and move and succeed:
        assert not backend.precreate_dirs
        backend.store("namespace1/nest1/key1", b"value1")
        backend.move("namespace1/nest1/key1", "namespace1a/nest1a/key1a")
        # test so the code expects pre-created dirs (but we do not have them!) and
        # initially does not do the mkdir. then it retries, does mkdir and move and succeeds:
        backend.precreate_dirs = True
        backend.store("namespace2/nest2/key2", b"value2")
        backend.move("namespace2/nest2/key2", "namespace2a/nest2a/key2a")


def test_move_replaces_existing(tested_backends, request):
    with get_backend_from_fixture(tested_backends, request) as backend:
        backend.store("key1", b"value1")
        backend.store("key2", b"value2")
        backend.move("key1", "key2")
        assert not backend.info("key1").exists
        assert backend.load("key2") == b"value1"


def test_parent_is_an_object(tested_backends, request):
    # a name below an object (not below a directory) does not exist, like on Windows, where the OS reports
    # such a path as not found (on POSIX, it is ENOTDIR).
    if tested_backends == "rclone_backend_created":
        # TODO: rclone's local backend answers ENOTDIR with HTTP 500 (not 404), so we get a BackendError.
        pytest.skip("rclone does not report a name below an object as not found")
    with get_backend_from_fixture(tested_backends, request) as backend:
        backend.store("key", b"value")
        assert not backend.info("key/child").exists
        with pytest.raises(ObjectNotFound):
            backend.load("key/child")
        with pytest.raises(ObjectNotFound):
            backend.hash("key/child")
        with pytest.raises(ObjectNotFound):
            backend.delete("key/child")
        assert backend.load("key") == b"value"


def test_posixfs_missing_parent_dirs(tmp_path):
    be = PosixFS(tmp_path / "missing_parent_dir1" / "missing_parent_dir2" / "store")
    be.create()  # this should work, auto-creating the missing parent dir(s)
    # try to use the store to make sure it works
    be.open()
    try:
        be.store("key", b"value")
    finally:
        be.close()


@pytest.mark.skipif(is_win32, reason="uses resource.RLIMIT_FSIZE, which is not available on windows")
@pytest.mark.parametrize("size", [1000, 1000000], ids=["fails-at-close", "fails-in-write"])
def test_posixfs_failed_write_leaves_no_tmpfile(posixfs_backend_created, size):
    # a file size limit makes writes beyond it fail with EFBIG (python ignores SIGXFSZ), so we get a real,
    # partially written temp file, like with a full disk. a small value fits into the file object's buffer
    # and only fails when it is flushed at close time, a big value already fails in write.
    import resource

    backend = posixfs_backend_created
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    with backend:
        resource.setrlimit(resource.RLIMIT_FSIZE, (512, hard))
        try:
            with pytest.raises(OSError) as exc_info:
                backend.store("key", b"x" * size)
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
        assert exc_info.value.errno == errno.EFBIG
        # the failed store must not leave anything behind, especially not a (partial) temp file:
        assert list(backend.base_path.iterdir()) == []
        assert not backend.info("key").exists
        # and the backend must still work normally:
        backend.store("key", b"x" * size)
        assert backend.load("key") == b"x" * size
        assert list_names(backend, ROOTNS) == ["key"]


def test_gather(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    with backend:
        backend.store("test/item1", b"0123456789")
        backend.store("test/item2", b"abcdefghij")
        sources = [("test/item2", 5, 2), ("test/item1", 2, 3), ("test/item1", 0, 1), ("test/item2", -3, 3)]
        assert backend.gather(sources) == b"fg234" + b"0" + b"hij"
        assert backend.gather(source for source in sources) == b"fg234" + b"0" + b"hij"
        assert backend.gather([]) == b""
        assert backend.gather([("test/item1", 0, 0)]) == b""

        # short read
        with pytest.raises(ReadRangeError):
            backend.gather([("test/item1", 2, 3), ("test/item2", 5, 20)])

        # nonexistent object
        with pytest.raises(ObjectNotFound):
            backend.gather([("test/item1", 0, 1), ("test/nonexistent", 0, 1)])

        # invalid sources
        with pytest.raises(ValueError):
            backend.gather([("test/item1", 0, None)])

    # Test must be open
    with pytest.raises(BackendMustBeOpen):
        backend.gather([("test/item1", 0, 1)])


def test_transfers_content(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    expected = not isinstance(backend, (PosixFS, REST))  # sftp, rclone, s3 transfer the content
    for op in "hash", "defrag":
        assert backend.transfers_content(op) is expected
    with pytest.raises(ValueError):
        backend.transfers_content("load")


def test_hash(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    with backend:
        data = b"hash me"
        expected_hash = hashlib.sha256(data).hexdigest()
        backend.store("test/item", data)
        assert backend.hash("test/item") == expected_hash
        assert backend.hash("test/item", algorithm="sha256") == expected_hash

        # Test unsupported algorithm
        with pytest.raises(ValueError, match="Unsupported hash algorithm"):
            backend.hash("test/item", algorithm="invalid_algo")

        # Large-ish data to test chunking
        large_data = b"a" * (2 * 1024 * 1024)
        expected_large_hash = hashlib.sha256(large_data).hexdigest()
        backend.store("test/large_item", large_data)
        assert backend.hash("test/large_item") == expected_large_hash

        # Test error for nonexistent object
        with pytest.raises(ObjectNotFound):
            backend.hash("test/nonexistent")

    # Test must be open
    with pytest.raises(BackendMustBeOpen):
        backend.hash("test/item")


@pytest.mark.skipif(not blake3_is_available, reason="blake3 package is not installed")
def test_hash_blake3(tested_backends, request):
    backend = get_backend_from_fixture(tested_backends, request)
    with backend:
        data = b"hash me"
        expected_hash = blake3(data).hexdigest()
        backend.store("test/item", data)
        assert backend.hash("test/item", algorithm="blake3") == expected_hash

        # Large-ish data to test chunking
        large_data = b"a" * (2 * 1024 * 1024)
        expected_large_hash = blake3(large_data).hexdigest()
        backend.store("test/large_item", large_data)
        assert backend.hash("test/large_item", algorithm="blake3") == expected_large_hash

        # Test error for nonexistent object
        with pytest.raises(ObjectNotFound):
            backend.hash("test/nonexistent", algorithm="blake3")


@pytest.mark.skipif(not (rest1_is_available and rest2_is_available), reason="REST1 and REST2 backends not available")
def test_nginx_dispatch(rest1_backend_created, rest2_backend_created):
    """
    Verify that Nginx correctly dispatches requests to two different
    borgstore server instances (based on the URL path).
    """
    be1 = rest1_backend_created
    be2 = rest2_backend_created

    with be1, be2:
        key = "dispatch-test-object"
        value1 = b"content-for-repo1"
        value2 = b"content-for-repo2"

        be1.store(key, value1)
        be2.store(key, value2)

        assert be1.load(key) == value1, "Backend1 content mismatch!"
        assert be2.load(key) == value2, "Backend2 content mismatch!"

        key = "only-in-repo1"
        value = b"content-for-repo1-only"
        be1.store(key, value)

        assert be1.load(key) == value, "Backend1 content mismatch!"
        with pytest.raises(ObjectNotFound):
            be2.load(key)


class _RcloneResponse:
    def __init__(self, text):
        self.text = text

    def json(self):
        return json.loads(self.text)


@pytest.mark.parametrize(
    "text",
    [
        '{"error": "failed", "input": {"fs": ":s3,secret_access_key=SECRET:bucket/"}, "status": 500}',
        "failed for :s3,secret_access_key=SECRET:bucket/",
    ],
)
def test_rclone_error_text_has_no_options(text):
    backend = Rclone(":s3,secret_access_key=SECRET:bucket")
    error_text = backend._error_text(_RcloneResponse(text))
    assert "failed" in error_text and "SECRET" not in error_text


@pytest.mark.skipif(not rclone_is_available, reason="rclone is not available")
def test_rclone_base_path_error_has_no_options(tmp_path):
    backend = get_rclone_backend(f"rclone::local,case_insensitive=false:{tmp_path / 'missing'}")
    with pytest.raises(BackendDoesNotExist) as exc_info:
        backend.destroy()
    assert "case_insensitive" not in str(exc_info.value)
