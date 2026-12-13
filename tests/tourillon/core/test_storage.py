# Copyright 2026 Tourillon Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from pathlib import Path
from unittest.mock import patch

import pytest

from tourillon.core.config import StorageConfig
from tourillon.core.models.storageschema import (
    Key,
    Keyspace,
    KeyTag,
    KVPair,
    KVRef,
    Obligation,
    PartitionAddress,
    Pid,
    Record,
    Tag,
    TagKind,
    Value,
)
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.spaces.hashspace import HashSpace
from tourillon.core.storage.cell import DigestCell
from tourillon.core.storage.local import LocalStore
from tourillon.core.storage.session import Session, SessionProvider
from tourillon.core.telemetry import build_noop_telemetry
from tourillon.infra.storage.lmdb_storage import LmdbStorageProvider
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon


def _local_record(wall_ms: int, data: bytes = b"value") -> Record:
    return Record(
        key=Key(
            Pid(1),
            Address(namespace=b"ns", key=b"key"),
            HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
        ),
        tag=Tag(kind=TagKind.LIVE),
        value=Value(data=data, quorum_write=1),
    )


@pytest.fixture
async def local_storage(tmp_path: Path):
    partitioner = Partitioner(hashspace=HashSpace(bits=8), pshift=4, gshift=1)
    storage = LmdbStorageProvider().create(
        StorageConfig(data_dir=str(tmp_path), group_size="8Mi")
    )
    local = LocalStore(storage, partitioner, build_noop_telemetry(), bucket_shift=4)
    try:
        yield local, storage, partitioner
    finally:
        await storage.close()


async def test_local_store_persists_versions_and_digests(local_storage) -> None:
    local, _, _ = local_storage
    first, second = _local_record(16), _local_record(32, b"new")
    address = PartitionAddress(first.key.pid, first.key.address)

    assert await local.get(address) is None
    assert await local.apply([first, second]) == ["applied", "applied"]
    assert await local.put(first) is False
    assert await local.get(address) == second
    assert (await local.timestamp()) == second.key.ts
    assert await local.read_records([first.key, second.key], 1) == ([first], 1)
    assert await local.read_records([first.key, second.key], 10000) == (
        [first, second],
        2,
    )

    roots = await local.roots([1, 2])
    assert roots[1] == DigestCell.of(first.key) + DigestCell.of(second.key)
    assert roots[2].empty
    assert [bucket for bucket, _ in await local.list_buckets(1)] == [1, 2]
    assert [bucket for bucket, _ in await local.list_buckets(1, reverse=True)] == [2, 1]
    assert [
        bucket for bucket, _ in await local.list_buckets(1, after=2, reverse=True)
    ] == [1]
    assert list((await local.buckets_until(1, upto=1)).keys()) == [1]
    assert await local.keys(limit=10) == [first.key, second.key]
    assert await local.keys(start=first.key, limit=10) == [second.key]
    assert await local.range_digest(first.key, second.key) == DigestCell()


async def test_storage_and_obligations_use_same_hlc_tiebreak(local_storage) -> None:
    local, _, _ = local_storage
    address = Address(namespace=b"ns", key=b"key")
    live = Record(
        key=Key(Pid(1), address, HLCTimestamp(16, 0, "node-9")),
        tag=Tag(kind=TagKind.LIVE),
        value=Value(data=b"value", quorum_write=1),
    )
    deleted = Record(
        key=Key(Pid(1), address, HLCTimestamp(16, 0, "node-10")),
        tag=Tag(kind=TagKind.TOMBSTONE),
        value=Value(data=b"", quorum_write=1),
    )

    assert await local.put(live)
    obligations = await local.hint(deleted, ["node-b"])
    assert await local.get(PartitionAddress(Pid(1), address)) == deleted
    assert await local.record_from_obligations(obligations) == {deleted.key: deleted}
    assert live.key.ts < deleted.key.ts


async def test_range_digest_stops_scanning_at_upper_bound(local_storage) -> None:
    local, storage, partitioner = local_storage
    records = [_local_record(i) for i in range(1, 4100)]
    provider = SessionProvider(storage, bucket_shift=4)
    async with provider.session(partitioner.group_for(1), write=True) as session:
        assert all(await session.put_record_many(records))

    original = Session.list_tags
    with patch.object(
        Session, "list_tags", autospec=True, side_effect=original
    ) as scan:
        cell = await local.range_digest(records[0].key, records[2].key)

    assert cell == DigestCell.of(records[1].key)
    assert scan.call_count == 1


async def test_apply_ignores_versions_outside_retention(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)

    assert await local.apply([mid, new]) == ["applied", "applied"]
    assert await local.apply([old, new]) == ["ignored_retention", "already_present"]
    assert await local.read_records([old.key], 10000) == ([], 1)


async def test_apply_batch_keeps_only_newest_versions(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)

    assert await local.apply([old, mid, new]) == [
        "ignored_retention",
        "applied",
        "applied",
    ]
    assert local.retention_versions == 2


async def test_apply_batches_address_scans_and_paginates_history(local_storage) -> None:
    local, storage, partitioner = local_storage
    records = [
        Record(
            key=Key(
                Pid(1),
                Address(namespace=b"ns", key=f"key-{index}".encode()),
                HLCTimestamp(wall_ms, 0, "node-a"),
            ),
            tag=Tag(kind=TagKind.LIVE),
            value=Value(data=b"value", quorum_write=1),
        )
        for index in range(3)
        for wall_ms in range(1, 4)
    ]
    provider = SessionProvider(storage, bucket_shift=4)
    async with provider.session(partitioner.group_for(1), write=True) as session:
        assert all(await session.put_record_many(records))

    original = Session.list_log_keys_many
    with (
        patch("tourillon.core.storage.local.SCAN_PAGE", 2),
        patch.object(
            Session, "list_log_keys_many", autospec=True, side_effect=original
        ) as scan,
    ):
        assert (
            await local.apply(records)
            == ["ignored_retention", "already_present", "already_present"] * 3
        )

    assert scan.call_count == 2
    assert [len(call.args[1]) for call in scan.call_args_list] == [3, 3]
    assert await local.read_records([record.key for record in records], 10000) == (
        [record for index, record in enumerate(records) if index % 3],
        9,
    )


async def test_apply_rolls_back_if_retention_pruning_fails(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)
    assert await local.apply([old, mid]) == ["applied", "applied"]

    with (
        patch.object(
            Session, "delete_record_many", side_effect=RuntimeError("prune failed")
        ),
        pytest.raises(RuntimeError, match="prune failed"),
    ):
        await local.apply([new])

    assert await local.read_records([old.key, mid.key, new.key], 10000) == (
        [old, mid],
        3,
    )
    assert (await local.roots([1]))[1] == DigestCell.of(old.key) + DigestCell.of(
        mid.key
    )


async def test_apply_limits_number_of_address_scans_per_batch(local_storage) -> None:
    local, _, _ = local_storage
    records = [
        Record(
            key=Key(
                Pid(1),
                Address(namespace=b"ns", key=f"key-{index}".encode()),
                HLCTimestamp(16, 0, "node-a"),
            ),
            tag=Tag(kind=TagKind.LIVE),
            value=Value(data=b"value", quorum_write=1),
        )
        for index in range(129)
    ]
    original = Session.list_log_keys_many
    with patch.object(
        Session, "list_log_keys_many", autospec=True, side_effect=original
    ) as scan:
        assert await local.apply(records) == ["applied"] * len(records)

    assert [len(call.args[1]) for call in scan.call_args_list] == [128, 1]


async def test_apply_prunes_stored_versions_outside_retention(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)
    for record in (old, mid):
        assert await local.put(record)

    assert await local.apply([new]) == ["applied"]

    keys = [old.key, mid.key, new.key]
    assert await local.read_records(keys, 10000) == ([mid, new], 3)
    assert (await local.roots([1]))[1] == DigestCell.of(mid.key) + DigestCell.of(
        new.key
    )


async def test_apply_without_newer_version_prunes_nothing(local_storage) -> None:
    local, _, _ = local_storage
    mid, new = _local_record(32), _local_record(48)
    assert await local.apply([mid, new]) == ["applied", "applied"]

    assert await local.apply([_local_record(16)]) == ["ignored_retention"]

    assert await local.read_records([mid.key, new.key], 10000) == ([mid, new], 2)


async def test_put_prunes_versions_outside_retention(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)

    for record in (old, mid, new):
        assert await local.put(record)

    keys = [old.key, mid.key, new.key]
    assert await local.read_records(keys, 10000) == ([mid, new], 3)
    assert (await local.roots([1]))[1] == DigestCell.of(mid.key) + DigestCell.of(
        new.key
    )


async def test_put_ignores_version_older_than_retained_set(local_storage) -> None:
    local, _, _ = local_storage
    mid, new = _local_record(32), _local_record(48)
    assert await local.put(mid)
    assert await local.put(new)

    assert not await local.put(_local_record(16))

    assert await local.read_records([mid.key, new.key], 10000) == ([mid, new], 2)


async def test_hint_prunes_versions_and_keeps_obligations(local_storage) -> None:
    local, _, _ = local_storage
    old, mid, new = _local_record(16), _local_record(32), _local_record(48)
    for record in (old, mid):
        assert await local.put(record)

    obligations = await local.hint(new, ["node-b"])

    assert await local.read_records([old.key, mid.key, new.key], 10000) == (
        [mid, new],
        3,
    )
    assert await local.list_obligations(None, 10) == obligations


async def test_hint_older_than_retained_set_writes_only_obligations(
    local_storage,
) -> None:
    local, _, _ = local_storage
    mid, new, old = _local_record(32), _local_record(48), _local_record(16)
    for record in (mid, new):
        assert await local.put(record)

    obligations = await local.hint(old, ["node-b"])

    assert await local.read_records([old.key], 10000) == ([], 1)
    assert await local.list_obligations(None, 10) == obligations
    assert await local.record_from_obligations(obligations) == {old.key: new}


async def test_local_store_rejects_invalid_retention(local_storage) -> None:
    _, storage, partitioner = local_storage

    with pytest.raises(ValueError, match="retention_versions"):
        LocalStore(storage, partitioner, build_noop_telemetry(), retention_versions=0)


async def test_remove_record_many_returns_key_tags_in_input_order(
    local_storage,
) -> None:
    _, storage, partitioner = local_storage
    first, second = _local_record(16), _local_record(32)
    hinted = Record(second.key, Tag.hint(second.tag, "node-b"), second.value)
    group = partitioner.group_for(first.key.pid.value)
    provider = SessionProvider(storage, bucket_shift=4)

    async with provider.session(group, write=True) as session:
        assert await session.put_record_many([first, hinted]) == [True, True]
        assert await session._remove_record_many([]) == []
        assert await session._remove_record_many(
            [hinted.key, _local_record(48).key, hinted.key]
        ) == [KeyTag(hinted.key, hinted.tag), None, None]


async def test_delete_record_many_updates_only_owned_digests(local_storage) -> None:
    local, storage, partitioner = local_storage
    first, second, third = _local_record(16), _local_record(32), _local_record(48)
    tombstone = Record(second.key, Tag(TagKind.TOMBSTONE), second.value)
    hinted = Record(third.key, Tag.hint(third.tag, "node-b"), third.value)
    group = partitioner.group_for(first.key.pid.value)
    provider = SessionProvider(storage, bucket_shift=4)

    async with provider.session(group, write=True) as session:
        assert await session.put_record_many([first, tombstone, hinted]) == [True] * 3
        assert await session.delete_record_many(iter(())) == []
        assert await session.delete_record_many(
            iter([hinted.key, first.key, first.key, _local_record(64).key])
        ) == [True, True, False, False]

    assert await local.read_records([first.key, second.key, third.key], 10000) == (
        [tombstone],
        3,
    )
    assert (await local.roots([1]))[1] == DigestCell.of(second.key)
    assert await local.list_buckets(1) == [(2, DigestCell.of(second.key))]

    async with provider.session(group, write=True) as session:
        assert await session.delete_record_many([second.key]) == [True]

    assert (await local.roots([1]))[1].empty
    assert await local.list_buckets(1) == []


@pytest.mark.parametrize("missing_space", [Keyspace.LOGS, Keyspace.TAGS])
async def test_delete_record_many_clears_incomplete_record_without_digest(
    local_storage, missing_space: Keyspace
) -> None:
    local, storage, partitioner = local_storage
    first, second = _local_record(16), _local_record(32)
    assert await local.apply([first, second]) == ["applied", "applied"]
    group = partitioner.group_for(first.key.pid.value)
    transactional = await storage.transactional_for(group)
    async with transactional.transaction(write=True) as txn:
        await txn.delete(KVRef(second.key.to_bytes(missing_space), missing_space)).get()

    provider = SessionProvider(storage, bucket_shift=4)
    async with provider.session(group, write=True) as session:
        assert await session.delete_record_many([first.key, second.key]) == [
            True,
            False,
        ]

    assert await local.read_records([first.key], 10000) == ([], 1)
    assert (await local.roots([1]))[1] == DigestCell.of(second.key)
    remaining = Keyspace.TAGS if missing_space == Keyspace.LOGS else Keyspace.LOGS
    async with transactional.transaction() as txn:
        pair = await txn.get(KVRef(second.key.to_bytes(remaining), remaining)).get()
        assert pair is None


async def test_local_store_rejects_invalid_requests(local_storage) -> None:
    local, _, _ = local_storage
    record = _local_record(1)
    hinted = Record(
        key=record.key, value=record.value, tag=Tag.hint(record.tag, "node-b")
    )
    with pytest.raises(ValueError, match="non-owned"):
        await local.put(hinted)
    with pytest.raises(ValueError, match="limit"):
        await local.keys(limit=0)
    with pytest.raises(ValueError, match="limit"):
        await local.list_obligations(limit=0)
    with pytest.raises(ValueError, match="limit"):
        await local.list_roots(limit=0)
    other = Record(
        key=Key(Pid(2), record.key.address, record.key.ts),
        value=record.value,
        tag=record.tag,
    )
    with pytest.raises(ValueError, match="same PID"):
        await local.range_digest(record.key, other.key)


async def test_obligations_are_loaded_and_removed_from_real_storage(
    local_storage,
) -> None:
    local, storage, partitioner = local_storage
    record = _local_record(16)
    obligation = Obligation("node-b", record.key)
    await local.put(record)
    transactional = await storage.transactional_for(
        partitioner.group_for(record.key.pid.value)
    )
    async with transactional.transaction(write=True) as txn:
        assert await txn.put(KVPair(obligation.to_bytes(), b"", Keyspace.META)).get()

    assert await local.list_obligations() == [obligation]
    assert await local.record_from_obligations([obligation]) == {record.key: record}
    await local.remove_obligations([obligation])
    assert await local.list_obligations() == []


async def test_read_repair_persists_version_and_obligations_together(
    local_storage,
) -> None:
    local, _, _ = local_storage
    older, newer = _local_record(16), _local_record(32, b"new")
    obligations = [Obligation("node-b", older.key), Obligation("node-c", older.key)]
    assert await local.hint(older, ["node-b", "node-c"]) == obligations
    assert await local.hint(newer, []) == []
    assert await local.hint(older, ["node-b", "node-c"]) == obligations
    assert await local.get(PartitionAddress(older.key.pid, older.key.address)) == newer
    assert await local.list_obligations() == obligations
    assert await local.record_from_obligations(obligations) == {older.key: newer}


async def test_read_repair_rolls_back_version_if_obligation_write_fails(
    local_storage, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tourillon.core.storage.session import Session

    local, _, _ = local_storage
    record = _local_record(16)

    async def fail(self, obligations) -> None:
        raise RuntimeError("obligation write failed")

    monkeypatch.setattr(Session, "put_obligations", fail)
    with pytest.raises(RuntimeError, match="obligation write failed"):
        await local.hint(record, ["node-b"])
    assert await local.get(PartitionAddress(record.key.pid, record.key.address)) is None
    assert await local.list_obligations() == []
    assert (await local.roots([1]))[1].empty


async def test_read_repair_rejects_non_owned_record(local_storage) -> None:
    local, _, _ = local_storage
    record = _local_record(16)
    hinted = Record(record.key, Tag.hint(record.tag, "node-b"), record.value)
    with pytest.raises(ValueError, match="owned"):
        await local.hint(hinted, ["node-b"])
    assert await local.list_obligations() == []


@pytest.mark.parametrize("newer_exists", [False, True])
async def test_hint_keeps_existing_record_with_same_or_newer_timestamp(
    local_storage, newer_exists: bool
) -> None:
    local, _, _ = local_storage
    record = _local_record(16)
    await local.put(record)
    if newer_exists:
        await local.put(_local_record(32, b"newer"))
    conflicting = _local_record(16, b"different")
    obligation = Obligation("node-b", conflicting.key)
    assert await local.hint(conflicting, ["node-b"]) == [obligation]
    assert await local.list_obligations() == [obligation]
    expected = _local_record(32, b"newer") if newer_exists else record
    assert (
        await local.get(PartitionAddress(record.key.pid, record.key.address))
        == expected
    )
    assert await local.record_from_obligations([obligation]) == {record.key: expected}


async def test_read_repair_survives_storage_restart(tmp_path: Path) -> None:
    partitioner = Partitioner(hashspace=HashSpace(bits=8), pshift=4, gshift=1)
    config = StorageConfig(data_dir=str(tmp_path), group_size="8Mi")
    record = _local_record(16)
    obligation = Obligation("node-b", record.key)
    storage = LmdbStorageProvider().create(config)
    local = LocalStore(storage, partitioner, build_noop_telemetry())
    await local.hint(record, ["node-b"])
    await storage.close()

    storage = LmdbStorageProvider().create(config)
    local = LocalStore(storage, partitioner, build_noop_telemetry())
    try:
        assert await local.list_obligations() == [obligation]
        assert await local.record_from_obligations([obligation]) == {record.key: record}
    finally:
        await storage.close()


async def test_root_pagination_covers_partition_zero_and_group_boundaries(
    local_storage,
) -> None:
    local, _, _ = local_storage
    template = _local_record(16)
    for pid in (0, 1, 7, 8, 15):
        record = Record(
            key=Key(Pid(pid), template.key.address, template.key.ts),
            value=template.value,
            tag=template.tag,
        )
        await local.put(record)

    assert [pid for pid, _ in await local.list_roots(limit=10)] == [0, 1, 7, 8, 15]
    assert [pid for pid, _ in await local.list_roots(after=1, limit=2)] == [7, 8]
    assert [pid for pid, _ in await local.list_roots(after=8, limit=2)] == [15]
    assert await local.list_roots(after=15, limit=2) == []
