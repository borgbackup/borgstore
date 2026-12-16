"""
BorgStore backend for rclone
"""

import os
import re
import subprocess
import json
import secrets
from typing import Iterator
import time
import socket

try:
    import requests
except ImportError:
    requests = None

from ._base import BackendBase, ItemInfo, validate_name, validate_value, StoreValue
from ._utils import make_range_header, ignore_sigint, redact_rclone_fs
from .errors import (
    BackendError,
    BackendDoesNotExist,
    BackendMustNotBeOpen,
    BackendMustBeOpen,
    BackendAlreadyExists,
    ObjectNotFound,
)

# rclone binary - expected to be on the path
RCLONE = os.environ.get("RCLONE_BINARY", "rclone")

# Debug HTTP requests and responses
RCLONE_DEBUG = os.environ.get("BORGSTORE_RCLONE_DEBUG", "0")
if RCLONE_DEBUG.strip().lower() in ("1", "true", "yes", "y", "on"):
    import logging
    import http.client as http_client

    http_client.HTTPConnection.debuglevel = 1
    logging.basicConfig()
    logging.getLogger().setLevel(logging.DEBUG)
    requests_log = logging.getLogger("requests.packages.urllib3")
    requests_log.setLevel(logging.DEBUG)
    requests_log.propagate = True


def get_rclone_backend(url):
    """Get rclone backend from URL.
    rclone:remote:
    rclone:remote:path
    """

    if not url.startswith("rclone:"):
        return None

    if requests is None:
        raise BackendDoesNotExist(
            "The rclone backend requires dependencies. Install them with: 'pip install borgstore[rclone]'"
        )

    try:
        # Check rclone is on the path
        info = json.loads(subprocess.check_output([RCLONE, "rc", "--loopback", "core/version"]))
    except Exception:
        raise BackendDoesNotExist("rclone binary not found on the path or not working properly")
    if info["decomposed"] < [1, 57, 0]:
        raise BackendDoesNotExist(f"rclone version must be at least v1.57.0 - found {info['version']}")

    rclone_regex = r"""
        rclone:
        (?P<path>(.*))
    """
    m = re.match(rclone_regex, url, re.VERBOSE)
    if m:
        # no URL-unquote here, we just pass through the rclone remote spec "as is"
        return Rclone(path=m["path"])


class Rclone(BackendBase):
    """BorgStore backend for rclone.

    This uses the rclone rc API to control an rclone rcd process.
    """

    precreate_dirs: bool = False
    HOST = "127.0.0.1"
    TRIES = 3  # try failed load/store operations this many times

    def __init__(self, path, *, do_fsync=False):
        if not path.endswith(":") and not path.endswith("/"):
            path += "/"
        self.fs = path
        self.process = None
        self.url = None
        self.user = "borg"
        self.password = secrets.token_urlsafe(32)

    def find_available_port(self):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((self.HOST, 0))
            return s.getsockname()[1]

    def check_port(self, port):
        with socket.socket() as s:
            try:
                s.connect((self.HOST, port))
                return True
            except ConnectionRefusedError:
                return False

    def open(self):
        """
        Start using the rclone server.
        """
        if self.process:
            raise BackendMustNotBeOpen()
        while not self.process:
            port = self.find_available_port()
            # Open rclone rcd listening on a random port with random auth
            args = [
                RCLONE,
                "rcd",
                "--rc-user",
                self.user,
                "--rc-addr",
                f"{self.HOST}:{port}",
                "--rc-serve",
                "--use-server-modtime",
            ]
            env = os.environ.copy()
            env["RCLONE_RC_PASS"] = self.password  # pass password by env var so it isn't in process list
            self.process = subprocess.Popen(
                args,
                stderr=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stdin=subprocess.DEVNULL,
                env=env,
                preexec_fn=ignore_sigint,
            )
            self.url = f"http://{self.HOST}:{port}/"
            # Wait for rclone to start up
            while self.process.poll() is None and not self.check_port(port):
                time.sleep(0.01)
            if self.process.poll() is None:
                self.noop("noop")
            else:
                self.process = None

    def close(self):
        """
        Stop using the rclone server.
        """
        if not self.process:
            raise BackendMustBeOpen()
        self.process.terminate()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process = None
        self.url = None

    def _requests(self, fn, *args, tries=1, **kwargs):
        """
        Run a call to the requests function fn with *args and **kwargs.

        It adds auth and decodes errors in a consistent way.

        It returns the response object.

        This will retry any 500 errors received from rclone 'tries' times, as these
        correspond to backend, protocol, or Internet errors.

        Note that rclone will retry all operations internally except those which
        stream data.
        """
        if not self.process or not self.url:
            raise BackendMustBeOpen()
        for try_number in range(tries):
            r = fn(*args, auth=(self.user, self.password), **kwargs)
            if r.status_code in (200, 206):
                return r
            text = self._error_text(r)
            if r.status_code == 404:
                raise ObjectNotFound(f"Not Found: error {r.status_code}: {text}")
            err = BackendError(f"rclone rc command failed: error {r.status_code}: {text}")
            if r.status_code != 500:
                break
        raise err

    def _error_text(self, r):
        """Return the error text of an rclone response, without the remote spec's inline options."""
        # rclone rc error responses echo the request parameters (including the remote spec) in "input",
        # so only use the "error" field of a JSON response.
        try:
            text = r.json()["error"]
        except (ValueError, KeyError, TypeError):
            text = r.text
        return str(text).replace(self.fs, redact_rclone_fs(self.fs))

    def _rpc(self, command, json_input, **kwargs):
        """
        Run the rclone command over the rclone API.

        Additional kwargs may be passed to requests.
        """
        if not self.url:
            raise BackendMustBeOpen()
        r = self._requests(requests.post, self.url + command, json=json_input, **kwargs)
        return r.json()

    def create(self):
        """Create (initialize) the rclone storage."""
        if self.process:
            raise BackendMustNotBeOpen()
        with self:
            try:
                if any(self.list("")):
                    raise BackendAlreadyExists(
                        f"rclone storage base path exists and isn't empty: {redact_rclone_fs(self.fs)}"
                    )
            except ObjectNotFound:
                pass
            self.mkdir("")

    def destroy(self):
        """Completely remove the rclone storage (and its contents)."""
        if self.process:
            raise BackendMustNotBeOpen()
        with self:
            info = self.info("")
            if not info.exists:
                raise BackendDoesNotExist(f"rclone storage base path does not exist: {redact_rclone_fs(self.fs)}")
            self._rpc("operations/purge", {"fs": self.fs, "remote": ""})

    def __enter__(self):
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def noop(self, value):
        """No-op request that returns the provided value."""
        return self._rpc("rc/noop", {"value": value})

    def mkdir(self, name: str) -> None:
        """Create directory/namespace <name>."""
        validate_name(name)
        self._rpc("operations/mkdir", {"fs": self.fs, "remote": name})

    def rmdir(self, name: str) -> None:
        """Remove directory/namespace <name>."""
        validate_name(name)
        self._rpc("operations/rmdir", {"fs": self.fs, "remote": name})

    def _to_item_info(self, remote, item):
        """Convert an rclone item at remote into a BorgStore ItemInfo."""
        if item is None:
            return ItemInfo(name=os.path.basename(remote), exists=False, directory=False, size=0)
        name = item["Name"]
        size = item["Size"]
        directory = item["IsDir"]
        # no atime/mtime: rclone's ModTime is the *client-side* mtime preserved across upload
        # (not stamped by the storage side), so it must not be reported as ItemInfo.mtime;
        # also, fetching it would need "noModTime": False, which on several remotes costs an
        # extra metadata read per object during list().
        return ItemInfo(name=name, exists=True, size=size, directory=directory)

    def info(self, name) -> ItemInfo:
        """Return information about <name>."""
        validate_name(name)
        try:
            result = self._rpc(
                "operations/stat",
                {"fs": self.fs, "remote": name, "opt": {"recurse": False, "noModTime": True, "noMimeType": True}},
            )
            item = result["item"]
        except ObjectNotFound:
            item = None
        return self._to_item_info(name, item)

    def load(self, name: str, *, size=None, offset=0) -> bytes:
        """Load value from <name>."""
        validate_name(name)
        headers = {}
        if offset < 0 and size is not None:
            if -offset - size <= 1024:
                # Optimization: if the part of the tail we don't need is small,
                # we just request the last N bytes and truncate locally.
                range_header = make_range_header(offset, size=None)
            else:
                info = self.info(name)
                range_header = make_range_header(offset, size, info.size)
        else:
            range_header = make_range_header(offset, size)
        if range_header:
            headers["Range"] = range_header
        r = self._requests(requests.get, f"{self.url}[{self.fs}]/{name}", tries=self.TRIES, headers=headers)
        content = r.content
        if offset < 0 and size is not None and size < len(content):
            content = content[:size]
        return content

    def store(self, name: str, value: StoreValue) -> None:
        """Store <value> into <name>."""
        validate_name(name)
        # requests puts a memoryview into the multipart body as it is, no copy needed.
        value = validate_value(value)
        files = {"file": (os.path.basename(name), value, "application/octet-stream")}
        params = {"fs": self.fs, "remote": os.path.dirname(name)}
        self._rpc("operations/uploadfile", None, tries=self.TRIES, params=params, files=files)

    def delete(self, name: str) -> None:
        """Delete <name>."""
        validate_name(name)
        self._rpc("operations/deletefile", {"fs": self.fs, "remote": name})

    def hash(self, name: str, algorithm: str = "sha256") -> str:
        validate_name(name)
        return super().hash(name, algorithm=algorithm)

    def move(self, curr_name: str, new_name: str) -> None:
        """Rename curr_name to new_name (overwrite target)."""
        validate_name(curr_name)
        validate_name(new_name)
        self._rpc(
            "operations/movefile", {"srcFs": self.fs, "srcRemote": curr_name, "dstFs": self.fs, "dstRemote": new_name}
        )

    def list(self, name: str) -> Iterator[ItemInfo]:
        """List the contents of <name>, non-recursively.

        The yielded ItemInfos are sorted alphabetically by name.
        """
        validate_name(name)
        result = self._rpc(
            "operations/list",
            {"fs": self.fs, "remote": name, "opt": {"recurse": False, "noModTime": True, "noMimeType": True}},
        )
        for item in result["list"]:
            name = item["Name"]
            try:
                validate_name(name)
            except ValueError:
                pass  # that file is likely not from us or is still uploading
            else:
                yield self._to_item_info(name, item)
