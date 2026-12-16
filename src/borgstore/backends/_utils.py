"""
Utilities for backend implementations.
"""

import re
import signal
import sys
from typing import Tuple, Optional


def redact_rclone_fs(fs: str) -> str:
    """
    Return an rclone remote spec for use in messages, without its inline options.

    Inline options ("remote,opt=value,...:path" or ":backend,opt=value,...:path") may hold
    credentials. Option values can be quoted and then contain any character, so everything
    after the first comma is replaced, including the path.
    """
    m = re.match(r":?[^,:]*,", fs)
    return m.group() + "***" if m else fs


def redact_url(url: str) -> str:
    """
    Return a backend URL for use in messages, without credentials.

    The URL may be invalid, so it is not parsed like a backend would parse it. Everything
    between the scheme and the last "@" (user info, s3/b2 access key and secret) is replaced,
    and the inline options of an rclone remote spec are removed (see redact_rclone_fs).
    "file:" URLs are returned unchanged. The scheme is compared case-insensitively, so that
    e.g. a mistyped "RCLONE:" URL also gets its inline options removed.
    """
    m = re.match(r"([A-Za-z][A-Za-z0-9+.-]*):(//)?", url)
    prefix = m.group() if m else ""
    scheme = m.group(1).lower() if m else ""
    rest = url[len(prefix) :]
    if scheme == "rclone":
        return prefix + redact_rclone_fs(rest)
    if scheme == "file" or "@" not in rest:
        return url
    return prefix + "***@" + rest.rpartition("@")[2]


def make_range_header(offset: int, size: Optional[int] = None, total_size: Optional[int] = None) -> Optional[str]:
    """
    Generate a standards compliant HTTP Range header.

    :param offset: offset in bytes. If negative, it is counted from the end of the file.
    :param size: number of bytes to load. If None, load until the end of the file.
    :param total_size: total size of the file. Required if offset < 0 and size is not None.
    :return: Range header value (e.g., "bytes=0-99") or None if no Range header is needed.
    """
    if offset < 0:
        if size is None:
            return f"bytes={offset}"
        else:
            if total_size is None:
                raise ValueError("total_size is required for negative offset with a specific size")
            start = total_size + offset
            return f"bytes={start}-{start + size - 1}"
    else:
        if size is None:
            return f"bytes={offset}-" if offset > 0 else None
        else:
            return f"bytes={offset}-{offset + size - 1}"


def parse_range_header(range_header: str) -> Tuple[int, Optional[int]]:
    """
    Parse a standards compliant HTTP Range header.
    Only supports "bytes" unit and single range specs.

    :param range_header: Range header value (e.g., "bytes=0-99", "bytes=100-", "bytes=-500").
    :return: A tuple (offset, size). offset is negative for suffix ranges.
    """
    if not range_header or not range_header.startswith("bytes="):
        return 0, None

    try:
        range_val = range_header.split("=")[1]
        if range_val.startswith("-"):
            # bytes=-SUFFIX
            return int(range_val), None
        elif "-" in range_val:
            # bytes=OFFSET- or bytes=OFFSET-END
            start_str, end_str = range_val.split("-")
            offset = int(start_str)
            size = None
            if end_str:
                size = int(end_str) - offset + 1
            return offset, size
    except (ValueError, IndexError):
        pass

    return 0, None


is_win32 = sys.platform in ("win32", "msys", "cygwin")


if not is_win32:

    def ignore_sigint():
        # SIGINT (Ctrl-C) is usually used by the user to interrupt the main process.
        # Problem: the signal is usually sent to all processes in the process group,
        # but we must not terminate subprocesses which are essential for operations
        # and a clean shutdown of the main process.
        # This function can be used in Popen(...,  preexec_fn=ignore_sigint) to let
        # the subprocess ignore SIGINT. Not supported on Windows.
        signal.signal(signal.SIGINT, signal.SIG_IGN)

else:
    ignore_sigint = None
