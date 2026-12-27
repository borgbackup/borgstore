"""Tests for PosixFS drop_cache support."""

import os
from contextlib import contextmanager

import pytest

from borgstore.backends.posixfs import PosixFS, get_file_backend

DATA = b"x" * 10000


@pytest.fixture()
def fadvise_calls(monkeypatch):
    """Record the posix_fadvise calls, also works on platforms that do not have it."""
    calls = []

    def posix_fadvise(fd, offset, length, advice):
        calls.append((os.fstat(fd).st_size, offset, length, advice))

    monkeypatch.setattr(os, "posix_fadvise", posix_fadvise, raising=False)
    monkeypatch.setattr(os, "POSIX_FADV_DONTNEED", 4, raising=False)
    return calls


@contextmanager
def opened_backend(tmp_path, **kwargs):
    be = PosixFS(tmp_path / "store", **kwargs)
    be.create()
    with be:
        be.store("key", DATA)
        yield be


def test_load_and_hash_drop_cache(tmp_path, fadvise_calls):
    with opened_backend(tmp_path, drop_cache=True) as be:
        assert fadvise_calls == []  # store does not drop anything
        assert be.load("key") == DATA
        assert fadvise_calls == [(len(DATA), 0, 0, os.POSIX_FADV_DONTNEED)]
        be.hash("key")
        assert fadvise_calls == [(len(DATA), 0, 0, os.POSIX_FADV_DONTNEED)] * 2


def test_partial_load_keeps_cache(tmp_path, fadvise_calls):
    with opened_backend(tmp_path, drop_cache=True) as be:
        assert be.load("key", size=10) == DATA[:10]
        assert be.load("key", offset=10) == DATA[10:]
        assert be.load("key", offset=-10) == DATA[-10:]
        assert be.gather([("key", 0, 10), ("key", 20, 10)]) == DATA[:20]
    assert fadvise_calls == []


def test_off_by_default(tmp_path, fadvise_calls):
    assert not get_file_backend((tmp_path / "store").as_uri()).drop_cache
    with opened_backend(tmp_path) as be:
        assert be.load("key") == DATA
        be.hash("key")
    assert fadvise_calls == []


def test_fadvise_unavailable(tmp_path, monkeypatch):
    monkeypatch.delattr(os, "posix_fadvise", raising=False)
    with opened_backend(tmp_path, drop_cache=True) as be:
        assert be.load("key") == DATA


def test_fadvise_failure_is_ignored(tmp_path, monkeypatch):
    def posix_fadvise(fd, offset, length, advice):
        raise OSError("not supported by this fs")

    monkeypatch.setattr(os, "posix_fadvise", posix_fadvise, raising=False)
    monkeypatch.setattr(os, "POSIX_FADV_DONTNEED", 4, raising=False)
    with opened_backend(tmp_path, drop_cache=True) as be:
        assert be.load("key") == DATA
        assert be.hash("key")
