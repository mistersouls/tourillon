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

from types import SimpleNamespace

import pytest

from tourillon.core.models.ae import BucketsResponse, KeysResponse, RootsResponse
from tourillon.core.models.storageschema import Key, Pid
from tourillon.core.services.diagnostic import AeDiagnostics
from tourillon.core.storage.cell import DigestCell
from tourlib.models.ae import (
    BucketListRequest,
    BucketRequest,
    PartitionRequest,
    PartitionsRequest,
    VersionRequest,
    VersionsRequest,
)
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon


class _View:
    def __init__(self, total: int, replicas: dict[int, tuple[str, ...]]) -> None:
        self.replicas = tuple(replicas.get(pid, ()) for pid in range(total))

    def hash(self, pids: list[int]) -> bytes:
        return bytes(16)


class _Store:
    retention_versions = 2
    bucket_shift = 10

    def __init__(
        self,
        buckets: dict[int, DigestCell] | None = None,
        versions: tuple[Key, ...] = (),
    ) -> None:
        self.buckets = buckets or {}
        self.versions = versions

    async def roots(self, pids: list[int]) -> dict[int, DigestCell]:
        return {pid: DigestCell() for pid in pids}

    async def list_buckets(
        self,
        _pid: int,
        after: int | None = None,
        limit: int = 64,
        *,
        reverse: bool = False,
    ) -> list[tuple[int, DigestCell]]:
        buckets = sorted(self.buckets.items(), reverse=reverse)
        if after is not None:
            buckets = [
                (bucket_id, cell)
                for bucket_id, cell in buckets
                if (bucket_id < after if reverse else bucket_id > after)
            ]
        return buckets[:limit]

    async def keys(
        self,
        start: Key,
        stop: Key,
        limit: int,
        *,
        include: list | None = None,
    ) -> list[Key]:
        start_bytes, stop_bytes = start.to_tag_bytes(), stop.to_tag_bytes()
        return [
            key
            for key in self.versions
            if start_bytes <= key.to_tag_bytes() < stop_bytes
        ][:limit]

    async def read_records(self, keys: tuple[Key, ...], _max_bytes: int):
        stored = set(self.versions)
        records = [SimpleNamespace(key=key) for key in keys if key in stored]
        return records, len(keys)


class _Caller:
    def __init__(
        self,
        roots: dict[str, dict[int, bytes]] | None = None,
        buckets: dict[str, dict[int, bytes]] | None = None,
        failures: dict[str, Exception] | None = None,
        versions: dict[str, tuple[Key, ...]] | None = None,
    ) -> None:
        self.roots = roots or {}
        self.buckets = buckets or {}
        self.failures = failures or {}
        self.versions = versions or {}
        self.calls: list[tuple[str, tuple[int, ...]]] = []
        self.bucket_calls = []
        self.version_calls = []

    async def rpc(self, peer, kind, request):
        if peer in self.failures:
            raise self.failures[peer]

        if kind == "ae.roots":
            pids = request.scope.pids
            self.calls.append((peer, pids))
            diffs = [
                [pid, self.roots[peer][pid]]
                for pid in pids
                if pid in self.roots.get(peer, {})
            ]
            return RootsResponse(tuple((pid, cell) for pid, cell in diffs)).to_dict()

        if kind == "ae.keys":
            self.version_calls.append((peer, request))
            keys = self.versions.get(peer, ())
            return KeysResponse(keys, keys[-1] if keys else None).to_dict()

        assert kind == "ae.buckets"
        self.bucket_calls.append((peer, request))
        cells = sorted(self.buckets.get(peer, {}).items(), reverse=request.reverse)
        if request.after is not None:
            cells = [
                (bucket_id, cell)
                for bucket_id, cell in cells
                if (
                    bucket_id < request.after
                    if request.reverse
                    else bucket_id > request.after
                )
            ]
        selected = cells[: request.limit]
        return BucketsResponse(
            tuple(selected),
            selected[-1][0] if len(selected) == request.limit else None,
        ).to_dict()


class _Topology:
    def __init__(self, nodes: set[str]) -> None:
        self._nodes = nodes

    async def snapshot(self):
        return SimpleNamespace(
            registry=SimpleNamespace(
                get=lambda node_id: node_id if node_id in self._nodes else None
            )
        )


def _service(
    replicas: dict[int, tuple[str, ...]],
    caller: _Caller,
    *,
    total: int = 64,
    nodes: set[str] | None = None,
    local_buckets: dict[int, DigestCell] | None = None,
    local_versions: tuple[Key, ...] = (),
) -> AeDiagnostics:
    return AeDiagnostics(
        "observer",
        SimpleNamespace(view=_View(total, replicas)),
        _Topology(nodes or {"node-2", "node-3", "observer"}),
        _Store(local_buckets, local_versions),
        caller,
    )


def _key(wall_ms: int, namespace: bytes, key: bytes) -> Key:
    return Key(
        Pid(42),
        Address(key, namespace),
        HLCTimestamp(wall_ms, 0, "node-1"),
    )


async def test_list_includes_data_on_any_expected_replica_not_observer() -> None:
    nonempty = DigestCell(count=1, digest=0).to_bytes()
    caller = _Caller(roots={"node-3": {42: nonempty}})
    service = _service({42: ("node-2", "node-3")}, caller)

    page = await service.partitions(PartitionsRequest(first=42, last=42))

    assert [entry.pid for entry in page.partitions] == [42]
    assert page.observer == "observer"
    assert [item.node_id for item in page.partitions[0].replicas] == [
        "node-2",
        "node-3",
    ]
    assert page.partitions[0].replicas[0].empty is True
    assert page.partitions[0].replicas[1].empty is False
    assert {peer for peer, _ in caller.calls} == {"node-2", "node-3"}
    assert "observer" not in {peer for peer, _ in caller.calls}


async def test_all_includes_empty_partition_and_detail_is_always_returned() -> None:
    service = _service({42: ("node-2", "node-3")}, _Caller())

    listed = await service.partitions(PartitionsRequest(all=True, first=42, last=42))
    detailed = await service.partition(PartitionRequest(42))

    assert [item.pid for item in listed.partitions] == [42]
    assert detailed.partition.pid == 42
    assert detailed.incomplete is False
    assert all(item.empty is True for item in listed.partitions[0].replicas)


async def test_unavailable_replica_is_unknown_not_empty() -> None:
    nonempty = DigestCell(count=1, digest=4).to_bytes()
    caller = _Caller(
        roots={"node-3": {42: nonempty}},
        failures={"node-2": TimeoutError()},
    )
    service = _service({42: ("node-2", "node-3")}, caller)

    page = await service.partitions(PartitionsRequest(first=42, last=42))

    assert [entry.pid for entry in page.partitions] == [42]
    assert page.partitions[0].replicas[0].root is None
    assert page.partitions[0].replicas[0].error == "timeout"
    assert page.partitions[0].replicas[1].empty is False
    assert page.incomplete


async def test_versions_lists_namespace_filtered_entries_and_paginates() -> None:
    first = _key(1000, b"users", b"alice")
    second = _key(1001, b"users", b"bob")
    hidden = _key(1002, b"other", b"carol")
    service = _service(
        {42: ("observer",)},
        _Caller(),
        local_versions=(first, second, hidden),
    )

    page = await service.versions(VersionsRequest(42, 0, namespace="users", limit=1))
    next_page = await service.versions(
        VersionsRequest(42, 0, namespace="users", limit=1, cursor=page.cursor)
    )

    assert [(entry.wall_ms, entry.key) for entry in page.versions] == [(1000, b"alice")]
    assert page.cursor == first.to_tag_bytes().hex()
    assert [(entry.wall_ms, entry.key) for entry in next_page.versions] == [
        (1001, b"bob")
    ]
    assert next_page.cursor is None


async def test_versions_compares_keys_across_expected_replicas() -> None:
    key = _key(1000, b"users", b"alice")
    caller = _Caller(versions={"node-2": (key,)})
    service = _service(
        {42: ("observer", "node-2")},
        caller,
        local_versions=(key,),
    )

    page = await service.versions(VersionsRequest(42, 0))

    assert len(page.versions) == 1
    assert [replica.present for replica in page.versions[0].replicas] == [True, True]
    assert "owned_only" not in caller.version_calls[0][1].to_dict()


async def test_version_finds_exact_hlc_and_unavailable_replicas_are_incomplete() -> (
    None
):
    selected = _key(1000, b"users", b"alice")
    other_time = _key(1001, b"users", b"bob")
    local = _service(
        {42: ("observer",)},
        _Caller(),
        local_versions=(selected, other_time),
    )

    page = await local.version(VersionRequest(42, 1000, 0, "node-1"))

    assert [(entry.wall_ms, entry.key) for entry in page.versions] == [(1000, b"alice")]
    assert page.bucket_id == 0

    unavailable = _service(
        {42: ("node-2",)},
        _Caller(failures={"node-2": TimeoutError()}),
    )
    incomplete = await unavailable.versions(VersionsRequest(42, 0))

    assert incomplete.versions == ()
    assert incomplete.incomplete


async def test_empty_default_page_reports_incomplete_peer_observation() -> None:
    caller = _Caller(failures={"node-2": TimeoutError()})
    service = _service({42: ("node-2", "node-3")}, caller)

    page = await service.partitions(PartitionsRequest(first=42, last=42))

    assert page.partitions == ()
    assert page.incomplete
    assert page.scanned == 1
    assert page.cursor is None


async def test_cursor_applies_after_pid_and_limit_counts_returned_partitions() -> None:
    nonempty = DigestCell(count=1, digest=9).to_bytes()
    caller = _Caller(
        roots={
            "node-2": {pid: nonempty for pid in range(6)},
            "node-3": {pid: nonempty for pid in range(6)},
        }
    )
    service = _service({pid: ("node-2", "node-3") for pid in range(6)}, caller, total=6)

    page = await service.partitions(
        PartitionsRequest(limit=2, cursor=1, first=0, last=5)
    )

    assert [entry.pid for entry in page.partitions] == [2, 3]
    assert page.scanned == 2
    assert page.cursor == 3
    assert page.partition_count == 6


async def test_owned_filter_excludes_observer_when_not_an_expected_replica() -> None:
    caller = _Caller()
    service = _service({42: ("node-2", "node-3")}, caller)

    page = await service.partitions(
        PartitionsRequest(all=True, owned="observer", first=42, last=42)
    )

    assert page.partitions == ()
    assert page.scanned == 1
    assert caller.calls == []


async def test_owner_must_exist_in_observer_topology() -> None:
    service = _service({42: ("node-2",)}, _Caller())

    with pytest.raises(ValueError, match="unknown node"):
        await service.partitions(PartitionsRequest(owned="missing", first=42, last=42))


async def test_partition_scan_has_a_work_budget_and_resumable_cursor() -> None:
    service = _service({}, _Caller(), total=5000)

    page = await service.partitions(PartitionsRequest())

    assert page.partitions == ()
    assert page.scanned == 4096
    assert page.cursor == 4095
    assert page.partition_count == 5000


async def test_partition_reports_timeout_as_an_incomplete_detail() -> None:
    service = _service(
        {42: ("node-2", "node-3")},
        _Caller(failures={"node-2": TimeoutError(), "node-3": TimeoutError()}),
    )

    detail = await service.partition(PartitionRequest(42))

    assert detail.incomplete
    assert all(replica.error == "timeout" for replica in detail.partition.replicas)


async def test_partition_rejects_unknown_partition() -> None:
    service = _service({}, _Caller(), total=8)

    with pytest.raises(ValueError, match="unknown partition: 8"):
        await service.partition(PartitionRequest(8))


async def test_bucket_pages_merge_replicas_in_descending_order_and_resume() -> None:
    local = DigestCell(1, 1)
    remote = DigestCell(2, 2)
    caller = _Caller(
        buckets={
            "node-2": {19: remote.to_bytes(), 18: local.to_bytes()},
        }
    )
    service = _service(
        {42: ("observer", "node-2")},
        caller,
        local_buckets={20: local, 18: local},
    )

    first = await service.buckets(BucketListRequest(pid=42, limit=2))
    second = await service.buckets(BucketListRequest(pid=42, limit=2, cursor=19))

    assert [entry.bucket_id for entry in first.buckets] == [20, 19]
    assert first.cursor == 19
    assert [entry.bucket_id for entry in second.buckets] == [18]
    assert second.cursor is None
    assert all(request.reverse for _, request in caller.bucket_calls)


async def test_bucket_detail_distinguishes_divergence_absence_and_timeout() -> None:
    local = DigestCell(1, 1)
    remote = DigestCell(2, 1)
    caller = _Caller(
        buckets={"node-2": {18: remote.to_bytes()}},
        failures={"node-3": TimeoutError()},
    )
    service = _service(
        {42: ("observer", "node-2", "node-3")},
        caller,
        local_buckets={18: local},
    )

    detail = await service.bucket(BucketRequest(pid=42, bucket_id=18))

    assert [replica.cell for replica in detail.replicas[:2]] == [
        local.to_bytes(),
        remote.to_bytes(),
    ]
    assert detail.replicas[2].cell is None
    assert detail.replicas[2].error == "timeout"
    assert detail.incomplete


async def test_bucket_diagnostics_reject_unknown_partition() -> None:
    service = _service({}, _Caller(), total=8)

    with pytest.raises(ValueError, match="unknown partition: 8"):
        await service.buckets(BucketListRequest(pid=8))
