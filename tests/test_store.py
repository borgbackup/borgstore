"""
Tests for the high-level Store API.
"""

import array
import hashlib
import time

import pytest

from . import key, list_store_names, list_store_names_sorted
from .test_backends import get_posixfs_test_backend  # noqa
from borgstore.backends.posixfs import PosixFS
from .test_backends import get_sftp_test_backend, sftp_is_available  # noqa
from .test_backends import get_rclone_test_backend, rclone_is_available  # noqa
from .test_backends import get_s3_test_backend, s3_is_available  # noqa
from .test_backends import blake3, blake3_is_available

from borgstore.constants import ROOTNS
from borgstore.store import Store, ItemInfo, ObjectNotFound, ReadRangeError
from borgstore.backends.errors import BackendURLInvalid

CONFIG = {"zero/": {"levels": [0]}, "one/": {"levels": [1]}, "two/": {"levels": [2]}}  # Layout used for most tests


@pytest.fixture()
def posixfs_store_created(tmp_path):
    store = Store(backend=get_posixfs_test_backend(tmp_path), config=CONFIG)
    store.create()
    try:
        yield store
    finally:
        store.destroy()


@pytest.fixture()
def sftp_store_created():
    store = Store(backend=get_sftp_test_backend(), config=CONFIG)
    store.create()
    try:
        yield store
    finally:
        store.destroy()


@pytest.fixture()
def rclone_store_created():
    store = Store(backend=get_rclone_test_backend(), config=CONFIG)
    store.create()
    try:
        yield store
    finally:
        store.destroy()


@pytest.fixture()
def s3_store_created():
    store = Store(backend=get_s3_test_backend(), config=CONFIG)
    store.create()
    try:
        yield store
    finally:
        store.destroy()


def test_basics(posixfs_store_created):
    ns = "two"
    k0 = key(0)
    v0 = b"value0"
    nsk0 = ns + "/" + k0
    with posixfs_store_created as store:
        # Round-trip
        store.store(nsk0, v0)
        assert store.load(nsk0) == v0

        # Check at a higher level: Store (automatic nesting)
        assert store.info(nsk0).exists
        assert not store.info(nsk0).directory
        assert store.info(nsk0).size == len(v0)
        # Check at a lower level: backend (no automatic nesting)
        assert store.backend.info("two/00").exists
        assert store.backend.info("two/00").directory
        assert store.backend.info("two/00/00").exists
        assert store.backend.info("two/00/00").directory
        assert store.backend.info("two/00/00/00000000").exists
        assert store.backend.info("two/00/00/00000000").size == len(v0)
        assert not store.backend.info("two/00/00/00000000").directory

        items = list(store.list(ns))
        assert len(items) == 1
        assert items[0].name == k0
        assert items[0].exists
        assert items[0].size == len(v0)
        assert not items[0].directory
        assert items[0].atime >= 0
        # posixfs: mtime is the (local) filesystem clock at store() time
        assert abs(items[0].mtime - time.time()) < 120
        assert abs(store.info(nsk0).mtime - time.time()) < 120

        store.delete(nsk0)

        # Check at a higher level: Store (automatic nesting)
        assert not store.info(nsk0).exists
        # Check at a lower level: backend (no automatic nesting)
        assert not store.backend.info("two/00/00/00000000").exists

        assert list(store.list(ns)) == []
        assert store.stats["backend_delete_calls"] == 1


def test_store_memoryview(posixfs_store_created):
    ns = "two"
    with posixfs_store_created as store:
        # a memoryview of a slice of a bigger buffer (that's what callers use to avoid copies)
        buffer = bytearray(b"0123456789" * 10)
        value = memoryview(buffer)[10:30]
        store.store(ns + "/" + key(0), value)
        assert store.load(ns + "/" + key(0)) == bytes(value)
        assert store.info(ns + "/" + key(0)).size == 20

        # the caller may reuse/modify its buffer afterwards, the stored value must not change.
        buffer[10:30] = b"x" * 20
        assert store.load(ns + "/" + key(0)) == b"0123456789" * 2

        # a memoryview with itemsize > 1: we store the bytes it consists of and
        # the stats volume is the number of bytes (not the number of items).
        array_value = array.array("I", range(16))  # itemsize 4
        store.store(ns + "/" + key(1), memoryview(array_value))
        assert store.load(ns + "/" + key(1)) == array_value.tobytes()
        assert store.stats["store_volume"] == 20 + 64

        # a non-contiguous memoryview can not be stored (we would have to copy it first)
        with pytest.raises(ValueError, match="C-contiguous"):
            store.store(ns + "/" + key(2), memoryview(buffer)[::2])


def test_defrag_nested(posixfs_store_created):
    ns = "two"  # nested! CONFIG has {"two/": {"levels": [2]}}
    v1 = b"0123456789"
    v2 = b"abcdefghij"
    with posixfs_store_created as store:
        store.store(ns + "/file1", v1)
        store.store(ns + "/file2", v2)

        # 1. Test defrag with explicit target
        sources = [("file1", 2, 3), ("file2", 5, 2)]
        expected_data = b"234fg"
        res = store.defrag(sources, target="target1", namespace=ns)
        assert res == "target1"
        assert store.load(ns + "/" + res) == expected_data

        # 2. Test defrag with algorithm (auto target name)
        res = store.defrag(sources, algorithm="sha256", namespace=ns)
        expected_hash = hashlib.sha256(expected_data).hexdigest()
        assert res == expected_hash
        assert store.load(ns + "/" + res) == expected_data

        # 3. Test defrag with short read
        with pytest.raises(ReadRangeError) as exc_info:
            store.defrag([("file1", 2, 20)], target="target2", namespace=ns)
        assert "Read range error from" in str(exc_info.value)
        assert "requested 20 bytes" in str(exc_info.value)


def test_gather_nested(posixfs_store_created):
    ns = "two"  # nested! CONFIG has {"two/": {"levels": [2]}}
    v1 = b"0123456789"
    v2 = b"abcdefghij"
    with posixfs_store_created as store:
        # the stats have the gather keys, even if gather was not called yet
        assert store.stats["gather_calls"] == 0
        assert store.stats["backend_gather_calls"] == 0
        assert store.stats["backend_gather_volume"] == 0

        store.store(ns + "/file1", v1)
        store.store(ns + "/file2", v2)

        # ranges from multiple items, multiple ranges from the same item, order is kept
        sources = [("file2", 5, 2), ("file1", 2, 3), ("file1", 0, 1), ("file2", -3, 3)]
        assert store.gather(sources, namespace=ns) == b"fg" + b"234" + b"0" + b"hij"
        assert store.stats["gather_calls"] == 1
        assert store.stats["gather_volume"] == 9
        assert store.stats["backend_gather_calls"] == 1
        assert store.stats["backend_gather_volume"] == 9

        # the caller can split the result, knowing the sizes
        data = memoryview(store.gather(sources, namespace=ns))
        pieces, pos = [], 0
        for _, _, size in sources:
            pieces.append(bytes(data[pos : pos + size]))
            pos += size
        assert pieces == [b"fg", b"234", b"0", b"hij"]

        # a generator works, too (validating the sources must not consume them)
        assert store.gather((source for source in sources), namespace=ns) == b"fg234" + b"0" + b"hij"

        # empty ranges and an empty list
        assert store.gather([("file1", 3, 0)], namespace=ns) == b""
        assert store.gather([], namespace=ns) == b""

        # short read
        with pytest.raises(ReadRangeError) as exc_info:
            store.gather([("file1", 2, 3), ("file2", 5, 20)], namespace=ns)
        assert "Read range error from" in str(exc_info.value)
        assert "requested 20 bytes" in str(exc_info.value)

        # unknown item
        with pytest.raises(ObjectNotFound):
            store.gather([("file1", 0, 1), ("nonexistent", 0, 1)], namespace=ns)

        # invalid sources
        for sources in [[("file1", 0)], [("file1", "0", 1)], [("file1", 0, -1)], [("file1", 0, None)]]:
            with pytest.raises(ValueError):
                store.gather(sources, namespace=ns)

        # soft-deleted item
        store.move(ns + "/file1", delete=True)
        with pytest.raises(ObjectNotFound):
            store.gather([("file1", 2, 3)], namespace=ns)
        assert store.gather([("file1", 2, 3)], namespace=ns, deleted=True) == b"234"


def test_gather_defrag_one_namespace(posixfs_store_created):
    # all items must be in the given namespace, so item names must not contain "/".
    with posixfs_store_created as store:
        store.store("one/file1", b"0123456789")
        store.store("two/file2", b"abcdefghij")
        # an item of the namespace works:
        assert store.gather([("file1", 2, 3)], namespace="one") == b"234"
        assert store.defrag([("file1", 2, 3)], target="target", namespace="one") == "target"
        # an item of another namespace (or an item name including the namespace) is rejected:
        for namespace, name in [("one", "../two/file2"), (None, "two/file2"), (None, "one/file1")]:
            with pytest.raises(ValueError, match="must not contain '/'"):
                store.gather([(name, 2, 3)], namespace=namespace)
            with pytest.raises(ValueError, match="must not contain '/'"):
                store.defrag([(name, 2, 3)], target="target", namespace=namespace)
        # also for the defrag target:
        with pytest.raises(ValueError, match="must not contain '/'"):
            store.defrag([("file1", 2, 3)], target="two/target", namespace="one")


@pytest.mark.skipif(not blake3_is_available, reason="blake3 package is not installed")
def test_defrag_nested_blake3(posixfs_store_created):
    ns = "two"  # nested! CONFIG has {"two/": {"levels": [2]}}
    v1 = b"0123456789"
    v2 = b"abcdefghij"
    with posixfs_store_created as store:
        store.store(ns + "/file1", v1)
        store.store(ns + "/file2", v2)

        sources = [("file1", 2, 3), ("file2", 5, 2)]
        expected_data = b"234fg"
        res = store.defrag(sources, algorithm="blake3", namespace=ns)
        assert res == blake3(expected_data).hexdigest()
        assert store.load(ns + "/" + res) == expected_data


def test_hash(posixfs_store_created):
    ns = "two"
    k0 = key(0)
    v0 = b"value0"
    nsk0 = ns + "/" + k0
    expected_hash = hashlib.sha256(v0).hexdigest()
    with posixfs_store_created as store:
        store.store(nsk0, v0)
        assert store.hash(nsk0) == expected_hash
        assert store.hash(nsk0, algorithm="sha256") == expected_hash

        # Test with soft-deletion
        store.move(nsk0, delete=True)
        assert store.hash(nsk0, deleted=True) == expected_hash

        # Test unsupported algorithm
        with pytest.raises(ValueError, match="Unsupported hash algorithm"):
            store.hash(nsk0, algorithm="invalid_algo", deleted=True)


@pytest.mark.skipif(not blake3_is_available, reason="blake3 package is not installed")
def test_hash_blake3(posixfs_store_created):
    ns = "two"
    k0 = key(0)
    v0 = b"value0"
    nsk0 = ns + "/" + k0
    expected_hash = blake3(v0).hexdigest()
    with posixfs_store_created as store:
        store.store(nsk0, v0)
        assert store.hash(nsk0, algorithm="blake3") == expected_hash

        # Test with soft-deletion
        store.move(nsk0, delete=True)
        assert store.hash(nsk0, algorithm="blake3", deleted=True) == expected_hash


@pytest.mark.parametrize("namespace,count", [("zero", 100), ("one", 1000)])
def test_scalability_count(posixfs_store_created, namespace, count):
    with posixfs_store_created as store:
        keys = [key(i) for i in range(count)]
        for k in keys:
            store.store(namespace + "/" + k, b"")
        assert list_store_names(store, namespace) == keys


@pytest.mark.skipif(not sftp_is_available, reason="SFTP is not available")
def test_scalability_big_values_sftp(sftp_store_created):
    count = 10
    ns = "zero"
    value = b"x" * 2**20
    with sftp_store_created as store:
        keys = [key(i) for i in range(count)]
        for k in keys:
            store.store(ns + "/" + k, value)
        for k in keys:
            assert store.load(ns + "/" + k) == value
        assert list_store_names(store, ns) == keys


@pytest.mark.skipif(not rclone_is_available, reason="rclone is not available")
def test_scalability_big_values_rclone(rclone_store_created):
    count = 10
    ns = "zero"
    value = b"x" * 2**20
    with rclone_store_created as store:
        keys = [key(i) for i in range(count)]
        for k in keys:
            store.store(ns + "/" + k, value)
        for k in keys:
            assert store.load(ns + "/" + k) == value
        assert list_store_names(store, ns) == keys


@pytest.mark.skipif(not s3_is_available, reason="s3 is not available")
def test_scalability_big_values_s3(s3_store_created):
    count = 10
    ns = "zero"
    value = b"x" * 2**20
    with s3_store_created as store:
        keys = [key(i) for i in range(count)]
        for k in keys:
            store.store(ns + "/" + k, value)
        for k in keys:
            assert store.load(ns + "/" + k) == value
        assert list_store_names(store, ns) == keys


def test_upgrade_levels(posixfs_store_created):
    k0, v0 = key(0), b"value0"
    ii0 = ItemInfo(k0, True, len(v0), False)
    k1, v1 = key(1), b"value1"
    ii1 = ItemInfo(k1, True, len(v0), False)

    # Start using the backend storage with nesting level 0:
    posixfs_store_created.set_levels({ROOTNS: [0]}, create=True)
    with posixfs_store_created as store:
        # Store k0 on level 0:
        store.store(k0, v0)
        assert store.find(k0) == "" + k0  # found on level 0
        assert store.info(k0)[:4] == ii0[:4]
        assert list_store_names(store, ROOTNS) == [k0]

    # Now upgrade to nesting level 1 (while keeping support for level 0), using the same backend storage:
    posixfs_store_created.set_levels({ROOTNS: [0, 1]}, create=True)
    with posixfs_store_created as store:
        # Does k0 still work?
        assert store.find(k0) == "" + k0  # found on level 0
        assert store.info(k0)[:4] == ii0[:4]
        assert list_store_names(store, ROOTNS) == [k0]
        # Store k1 on level 1:
        store.store(k1, v1)
        assert store.find(k1) == "00/" + k1  # found on level 1
        assert store.info(k1)[:4] == ii1[:4]
        assert list_store_names_sorted(store, ROOTNS) == [k0, k1]
        store.delete(k1)  # just to have it out of the way

        # Check what happens when overwriting k0 (on level 0) with a new value:
        v0new = b"value0new"
        ii0new = ItemInfo(k0, True, 9, False)
        store.store(k0, v0new)
        assert store.find(k0) == "" + k0  # still found on level 0
        assert store.info(k0)[:4] == ii0new[:4]
        # k0 should show up only once, as we overwrote the level 0 item:
        assert list_store_names(store, ROOTNS) == [k0]
        assert store.load(k0) == v0new


def test_downgrade_levels(posixfs_store_created):
    k0, v0 = key(0), b"value0"
    ii0 = ItemInfo(k0, True, len(v0), False)
    k1, v1 = key(1), b"value1"
    ii1 = ItemInfo(k1, True, len(v0), False)

    # Start using the backend storage with nesting level 1:
    posixfs_store_created.set_levels({ROOTNS: [1]}, create=True)
    with posixfs_store_created as store:
        # Store k1 on level 1:
        store.store(k1, v1)
        assert store.find(k1) == "00/" + k1  # found on level 1
        assert store.info(k1)[:4] == ii1[:4]
        assert list_store_names(store, ROOTNS) == [k1]

    # Now downgrade to nesting level 0 (while keeping support for level 1), using the same backend storage:
    posixfs_store_created.set_levels({ROOTNS: [1, 0]}, create=True)
    with posixfs_store_created as store:
        # Does k1 still work?
        assert store.find(k1) == "00/" + k1  # found on level 1
        assert store.info(k1)[:4] == ii1[:4]
        assert list_store_names(store, ROOTNS) == [k1]
        # Store k0 on level 0:
        store.store(k0, v0)
        assert store.find(k0) == "" + k0  # found on level 0
        assert store.info(k0)[:4] == ii0[:4]
        assert list_store_names_sorted(store, ROOTNS) == [k0, k1]
        store.delete(k0)  # just to have it out of the way

        # Check what happens when overwriting k1 (on level 1) with a new value:
        v1new = b"value1new"
        ii1new = ItemInfo(k1, True, 9, False)
        store.store(k1, v1new)
        assert store.find(k1) == "00/" + k1  # still found on level 1
        assert store.info(k1)[:4] == ii1new[:4]
        # k1 should show up only once, as we overwrote the level 1 item:
        assert list_store_names(store, ROOTNS) == [k1]
        assert store.load(k1) == v1new


def test_move_delete_undelete(posixfs_store_created):
    ns = "zero"
    k0, v0 = key(0), b"value0"
    nsk0 = ns + "/" + k0
    k1, v1 = key(1), b"value1"
    nsk1 = ns + "/" + k1
    with posixfs_store_created as store:
        store.store(nsk0, v0)
        store.store(nsk1, v1)
        # Delete
        store.move(nsk0, delete=True)  # soft-delete
        assert list_store_names(store, ns, deleted=False) == [k1]
        assert list_store_names(store, ns, deleted=True) == [k0]
        # Undelete
        store.move(nsk0, undelete=True)  # undelete a previously soft-deleted item
        assert list_store_names(store, ns, deleted=False) == [k0, k1]
        assert list_store_names(store, ns, deleted=True) == []
        # Delete again, while a soft-deleted item of the same name exists
        store.move(nsk0, delete=True)  # soft-delete
        store.store(nsk0, v0)  # same name again
        store.move(nsk0, delete=True)  # soft-delete, replacing the already soft-deleted item
        assert list_store_names(store, ns, deleted=False) == [k1]
        assert list_store_names(store, ns, deleted=True) == [k0]


def test_move_change_level(posixfs_store_created):
    k0, v0 = key(0), b"value0"
    posixfs_store_created.set_levels({ROOTNS: [0]}, create=True)
    with posixfs_store_created as store:
        store.store(k0, v0)  # Store on level 0
        assert store.find(k0) == "" + k0  # Now on level 0
    posixfs_store_created.set_levels({ROOTNS: [0, 1]}, create=True)
    with posixfs_store_created as store:
        store.move(k0, change_level=True)
        assert store.find(k0) == "00/" + k0  # Now on level 1


def test_move_generic(posixfs_store_created):
    # Rename; stay in the same namespace/directory
    k_curr, k_new, value = "zero/aaa", "zero/bbb", b"value"
    with posixfs_store_created as store:
        store.store(k_curr, value)
        store.move(k_curr, k_new)
        assert store.load(k_new) == value
    # Move; change namespace/directory
    k_curr, k_new, value = "one/00000000", "two/00000000", b"value"
    with posixfs_store_created as store:
        store.store(k_curr, value)
        store.move(k_curr, k_new)
        assert store.load(k_new) == value


def test_nesting_config(posixfs_store_created):
    empty = b""
    with posixfs_store_created as store:
        store.store("zero/something", empty)
        store.store("one/1234", empty)
        store.store("two/12345678", empty)
        assert store.find("zero/something") == "zero/something"
        assert store.find("one/1234") == "one/12/1234"
        assert store.find("two/12345678") == "two/12/34/12345678"


def test_load_partial(posixfs_store_created):
    key = "zero/key"
    with posixfs_store_created as store:
        store.store(key, b"0123456789")
        assert store.load(key) == b"0123456789"
        assert store.load(key, size=3) == b"012"
        assert store.load(key, offset=5) == b"56789"
        assert store.load(key, offset=4, size=4) == b"4567"


def test_list_is_sorted(posixfs_store_created):
    # The flat list we get from backend.list is sorted.
    # If all items are on the same level, this implies that Store.list is also sorted,
    # although it performs no sorting of its own.
    empty = b""
    unsorted_keys = "0012", "0000", "9999", "9988", "5566", "6655", "3322", "3300"
    sorted_keys = sorted(unsorted_keys)
    with posixfs_store_created as store:
        for key in unsorted_keys:
            store.store(f"zero/{key}", empty)
        assert list_store_names(store, "zero") == sorted_keys
        for key in unsorted_keys:
            store.store(f"one/{key}", empty)
        assert list_store_names(store, "one") == sorted_keys
        for key in unsorted_keys:
            store.store(f"two/{key}", empty)
        assert list_store_names(store, "two") == sorted_keys


def test_stats(posixfs_store_created):
    with posixfs_store_created as store:
        ns, key, value = "zero", "zero/key", b""
        assert store._stats == {}
        # Calls
        store.store(key, value)
        assert store._stats["store_calls"] == 1
        store.store(key, value)
        assert store._stats["store_calls"] == 2
        store.load(key)
        assert store._stats["load_calls"] == 1
        assert store._stats["store_calls"] == 2
        list(store.list(ns))
        assert store._stats["list_calls"] == 1
        # Timings (in ns; thus > 0 in any case)
        assert store._stats["list_time"] > 0
        assert store._stats["load_time"] > 0
        assert store._stats["store_time"] > 0
        # Volume
        assert store._stats["load_volume"] == 0
        assert store._stats["store_volume"] == 0
        value = bytes(100)
        store.store(key, value)
        assert store._stats["store_volume"] == 100
        store.store(key, value)
        assert store._stats["store_volume"] == 200
        store.load(key)
        assert store._stats["load_volume"] == 100
        store.load(key)
        assert store._stats["load_volume"] == 200

        # Without a cache backend, cache_enabled is False and there are no other cache stats
        stats = store.stats
        assert stats["cache_enabled"] is False
        assert {k for k in stats if k.startswith("cache_")} == {"cache_enabled"}

        # Assert primary backend stats are tracked accurately
        assert stats["backend_store_calls"] == 4
        assert stats["backend_store_volume"] == 200
        assert stats["backend_load_calls"] == 3
        assert stats["backend_load_volume"] == 200
        assert stats["backend_delete_calls"] == 0


def test_transfers_content(posixfs_store_created):
    store = posixfs_store_created
    assert store.transfers_content("hash") is False
    assert store.transfers_content("defrag") is False
    with pytest.raises(ValueError):
        store.transfers_content("load")


def test_quota_no_quota(posixfs_store_created):
    with posixfs_store_created as store:
        q = store.quota()
        assert q == dict(limit=-1, usage=-1)


def test_quota_with_quota(tmp_path):
    quota_limit = 1000000
    be = PosixFS(tmp_path / "store", quota=quota_limit)
    store = Store(backend=be, config=CONFIG)
    store.create()
    try:
        with store:
            q = store.quota()
            assert q["limit"] == quota_limit
            assert q["usage"] == 0
            # store some data and check usage updates
            store.store("two/" + key(0), b"x" * 1000)
            q = store.quota()
            assert q["limit"] == quota_limit
            assert q["usage"] == 1000
    finally:
        store.destroy()


@pytest.mark.parametrize(
    "url",
    [
        "foo://user:SECRET@host/path",
        "s4:keyid:SECRET@https://s3.example.com/bucket/path",
        "s3:keyid:SECRET@SECRET@https://s3.example.com/bucket/path",
    ],
)
def test_invalid_url_error_has_no_credentials(url, tmp_path, monkeypatch):
    from unittest.mock import MagicMock

    monkeypatch.setattr("borgstore.backends.s3.boto3", MagicMock())  # parsing an s3: URL needs boto3
    with pytest.raises(BackendURLInvalid) as exc_info:
        Store(url=url, config=CONFIG)
    assert "SECRET" not in str(exc_info.value)
    with pytest.raises(BackendURLInvalid) as exc_info:
        Store(url=tmp_path.as_uri(), config=CONFIG, cache_url=url)
    assert "SECRET" not in str(exc_info.value)
