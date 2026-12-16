from borgstore.backends._utils import make_range_header, parse_range_header, redact_url, redact_rclone_fs
import pytest


def test_make_range_header():
    # From start
    assert make_range_header(0) is None
    assert make_range_header(100) == "bytes=100-"
    assert make_range_header(100, 50) == "bytes=100-149"
    assert make_range_header(0, 50) == "bytes=0-49"

    # From end
    assert make_range_header(-100) == "bytes=-100"
    assert make_range_header(-100, 50, 1000) == "bytes=900-949"

    with pytest.raises(ValueError):
        make_range_header(-100, 50)


def test_parse_range_header():
    assert parse_range_header(None) == (0, None)
    assert parse_range_header("") == (0, None)
    assert parse_range_header("invalid") == (0, None)
    assert parse_range_header("bytes=invalid") == (0, None)

    assert parse_range_header("bytes=100-") == (100, None)
    assert parse_range_header("bytes=100-149") == (100, 50)
    assert parse_range_header("bytes=0-49") == (0, 50)

    assert parse_range_header("bytes=-100") == (-100, None)


@pytest.mark.parametrize(
    "url, expected",
    [
        ("s3:keyid:sec/ret@https://s3.example.com/bucket/path", "s3:***@https://s3.example.com/bucket/path"),
        ("b2:profile@/bucket/path", "b2:***@/bucket/path"),
        ("s3:/bucket/path", "s3:/bucket/path"),
        ("https://user:pass/word@host:1234/", "https://***@host:1234/"),
        ("http://host/path", "http://host/path"),
        ("sftp://user@host/path", "sftp://***@host/path"),
        ("rclone::s3,secret_access_key='sec:ret,x':bucket/path", "rclone::s3,***"),
        ("rclone:remote:path", "rclone:remote:path"),
        ("RCLONE:remote,pass=secret:path", "RCLONE:remote,***"),
        ("file:///tmp/a@b", "file:///tmp/a@b"),
        ("FILE:///tmp/a@b", "FILE:///tmp/a@b"),
        ("no-scheme:x@y", "no-scheme:***@y"),
        ("x@y", "***@y"),
    ],
)
def test_redact_url(url, expected):
    assert redact_url(url) == expected


@pytest.mark.parametrize(
    "fs, expected",
    [
        ("remote,pass=secret:path", "remote,***"),
        (':s3,secret_access_key="sec:ret":bucket/path', ":s3,***"),
        ("remote:path,with,commas", "remote:path,with,commas"),
        (":local:/tmp/path", ":local:/tmp/path"),
    ],
)
def test_redact_rclone_fs(fs, expected):
    assert redact_rclone_fs(fs) == expected
