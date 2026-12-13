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

import asyncio
from collections import defaultdict
from collections.abc import Mapping

from tourillon.core.ae.tracker import ViewTracker
from tourillon.core.ae.view import ReplicaView
from tourillon.core.exceptions import AntiEntropyRejectError
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.models.ae import (
    BucketsRequest as PeerBucketsRequest,
)
from tourillon.core.models.ae import (
    BucketsResponse as PeerBucketsResponse,
)
from tourillon.core.models.ae import (
    KeysRequest,
    KeysResponse,
    RootsRequest,
    RootsResponse,
    Scope,
)
from tourillon.core.models.storageschema import Key, Pid
from tourillon.core.peer.caller import Caller
from tourillon.core.storage.cell import DigestCell
from tourillon.core.storage.local import LocalStore
from tourlib.constant import MAX_KEY_LEN, MAX_NAMESPACE_LEN, MAX_NODE_ID_LEN_BYTES
from tourlib.exceptions import ProtocolError, ResponseError
from tourlib.models.ae import (
    BucketDetail,
    BucketEntry,
    BucketListPage,
    BucketListRequest,
    BucketReplica,
    BucketRequest,
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
    VersionEntry,
    VersionReplica,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

SCAN_BUDGET = 4096
SCAN_BATCH = 32
PEER_CONCURRENCY = 8
PAGE_TIMEOUT = 15.0
PEER_TIMEOUT = 3.0
VERSION_SCAN_BUDGET = 4096
_EMPTY_CELL = DigestCell().to_bytes()


class AeDiagnostics:
    def __init__(
        self,
        node_id: str,
        tracker: ViewTracker,
        topology: TopologyManager,
        local_store: LocalStore,
        caller: Caller,
    ) -> None:
        self._node_id = node_id
        self._tracker = tracker
        self._topology = topology
        self._local_store = local_store
        self._caller = caller

    async def partitions(self, request: PartitionsRequest) -> PartitionsPage:
        view = self._ready_view()
        total = len(view.replicas)
        first, last = self._bounds(request, total)
        await self._validate_owner(request.owned)

        return await self._list(request, first, last, view)

    async def partition(self, request: PartitionRequest) -> PartitionDetail:
        view = self._ready_view()
        total = len(view.replicas)

        if request.pid >= total:
            raise ValueError(f"unknown partition: {request.pid}")

        try:
            async with asyncio.timeout(PAGE_TIMEOUT):
                entry = (
                    await self._inspect(
                        (request.pid,), view, asyncio.Semaphore(PEER_CONCURRENCY)
                    )
                )[request.pid]
        except TimeoutError:
            entry = _unknown_partition(
                request.pid, view.replicas[request.pid], "timeout"
            )

        return PartitionDetail(self._node_id, entry)

    async def buckets(self, request: BucketListRequest) -> BucketListPage:
        view = self._ready_view()
        self._validate_pid(request.pid, view)
        replicas = view.replicas[request.pid]
        semaphore = asyncio.Semaphore(PEER_CONCURRENCY)
        observations = await asyncio.gather(
            *(
                self._observe_bucket_page(
                    peer, request.pid, request.cursor, request.limit, view, semaphore
                )
                for peer in replicas
            )
        )
        cells_by_peer = {peer: cells for peer, cells, _ in observations}
        errors_by_peer = {peer: error for peer, _, error in observations}
        bucket_ids = sorted(
            {bucket_id for cells in cells_by_peer.values() for bucket_id in cells},
            reverse=True,
        )
        selected = bucket_ids[: request.limit]
        buckets = tuple(
            BucketEntry(
                bucket_id,
                tuple(
                    BucketReplica(
                        peer,
                        cells_by_peer[peer].get(bucket_id),
                        errors_by_peer[peer],
                    )
                    for peer in replicas
                ),
            )
            for bucket_id in selected
        )

        return BucketListPage(
            observer=self._node_id,
            pid=request.pid,
            replicas=replicas,
            buckets=buckets,
            cursor=selected[-1] if len(bucket_ids) >= request.limit else None,
            incomplete=any(error is not None for error in errors_by_peer.values()),
        )

    async def bucket(self, request: BucketRequest) -> BucketDetail:
        view = self._ready_view()
        self._validate_pid(request.pid, view)
        semaphore = asyncio.Semaphore(PEER_CONCURRENCY)
        observations = await asyncio.gather(
            *(
                self._observe_bucket(
                    peer, request.pid, request.bucket_id, view, semaphore
                )
                for peer in view.replicas[request.pid]
            )
        )

        return BucketDetail(
            observer=self._node_id,
            pid=request.pid,
            bucket_id=request.bucket_id,
            replicas=tuple(
                BucketReplica(peer, cell, error) for peer, cell, error in observations
            ),
        )

    async def versions(self, request: VersionsRequest) -> VersionsPage:
        view = self._ready_view()
        self._validate_pid(request.pid, view)
        first = 0 if request.first_wall_ms is None else request.first_wall_ms
        last = (1 << 64) - 1 if request.last_wall_ms is None else request.last_wall_ms

        return await self._version_page(
            request.pid,
            request.bucket_id,
            first,
            last,
            request.namespace,
            request.limit,
            request.cursor,
            view,
        )

    async def version(self, request: VersionRequest) -> VersionsPage:
        view = self._ready_view()
        self._validate_pid(request.pid, view)
        bucket_id = request.wall_ms >> self._local_store.bucket_shift

        return await self._version_page(
            request.pid,
            bucket_id,
            request.wall_ms,
            request.wall_ms,
            None,
            request.limit,
            request.cursor,
            view,
            (request.wall_ms, request.counter, request.node_id),
        )

    async def _version_page(
        self,
        pid: int,
        bucket_id: int,
        first_wall_ms: int,
        last_wall_ms: int,
        namespace: str | None,
        limit: int,
        cursor: str | None,
        view: ReplicaView,
        timestamp: tuple[int, int, str] | None = None,
    ) -> VersionsPage:
        replicas = view.replicas[pid]
        bucket_first = bucket_id << self._local_store.bucket_shift
        bucket_last = min(
            (bucket_first + (1 << self._local_store.bucket_shift) - 1),
            (1 << 64) - 1,
        )
        first_wall_ms = max(first_wall_ms, bucket_first)
        last_wall_ms = min(last_wall_ms, bucket_last)

        if first_wall_ms > last_wall_ms:
            return VersionsPage(
                self._node_id, pid, bucket_id, replicas, (), None, False
            )

        start, stop, after = self._version_bounds(
            pid, first_wall_ms, last_wall_ms, cursor
        )
        semaphore = asyncio.Semaphore(PEER_CONCURRENCY)
        observations = await asyncio.gather(
            *(
                self._observe_versions(
                    peer,
                    pid,
                    bucket_id,
                    start,
                    stop,
                    after,
                    namespace,
                    timestamp,
                    view,
                    semaphore,
                )
                for peer in replicas
            )
        )
        keys_by_peer = {peer: keys for peer, keys, _, _, _ in observations}
        errors_by_peer = {peer: error for peer, _, error, _, _ in observations}
        truncated_cursors = [
            last_key
            for _, _, _, last_key, truncated in observations
            if truncated and last_key is not None
        ]
        truncated = bool(truncated_cursors)
        keys = sorted(
            set().union(*(set(peer_keys) for peer_keys in keys_by_peer.values())),
            key=lambda key: key.to_tag_bytes(),
        )
        scan_cursor = (
            min(truncated_cursors, key=lambda key: key.to_tag_bytes())
            if truncated
            else None
        )
        if scan_cursor is not None:
            keys = [
                key for key in keys if key.to_tag_bytes() <= scan_cursor.to_tag_bytes()
            ]
        selected = keys[:limit]
        entries = tuple(
            VersionEntry(
                wall_ms=key.ts.wall_ms,
                counter=key.ts.counter,
                node_id=key.ts.node_id,
                namespace=key.address.namespace,
                key=key.address.key,
                replicas=tuple(
                    VersionReplica(
                        peer,
                        (
                            None
                            if errors_by_peer[peer] is not None
                            else key in keys_by_peer[peer]
                        ),
                        errors_by_peer[peer],
                    )
                    for peer in replicas
                ),
            )
            for key in selected
        )
        next_cursor = None
        if len(keys) > limit or (truncated and len(keys) == limit):
            next_cursor = selected[-1].to_tag_bytes().hex()
        elif scan_cursor is not None:
            next_cursor = scan_cursor.to_tag_bytes().hex()

        return VersionsPage(
            observer=self._node_id,
            pid=pid,
            bucket_id=bucket_id,
            replicas=replicas,
            versions=entries,
            cursor=next_cursor,
            incomplete=truncated
            or any(error is not None for error in errors_by_peer.values()),
        )

    @staticmethod
    def _version_bounds(
        pid: int,
        first_wall_ms: int,
        last_wall_ms: int,
        cursor: str | None,
    ) -> tuple[Key, Key, Key | None]:
        start = Key(Pid(pid), Address(b"", b""), HLCTimestamp(first_wall_ms, 0, ""))
        after = None
        if cursor is not None:
            try:
                after = Key.from_tag_bytes(bytes.fromhex(cursor))
            except (ValueError, UnicodeDecodeError) as exc:
                raise ValueError("cursor must be an encoded version key") from exc
            if after.pid.value != pid:
                raise ValueError("cursor belongs to a different partition")
            if not first_wall_ms <= after.ts.wall_ms <= last_wall_ms:
                raise ValueError("cursor is outside the requested time range")
            if after.to_tag_bytes() > start.to_tag_bytes():
                start = after

        if last_wall_ms < (1 << 64) - 1:
            stop = Key(
                Pid(pid),
                Address(b"", b""),
                HLCTimestamp(last_wall_ms + 1, 0, ""),
            )
        else:
            stop = _maximum_key(pid)

        if after is not None and after.to_tag_bytes() >= stop.to_tag_bytes():
            raise ValueError("cursor is outside the requested time range")

        return start, stop, after

    async def _observe_versions(
        self,
        peer: str,
        pid: int,
        bucket_id: int,
        start: Key,
        stop: Key,
        after: Key | None,
        namespace: str | None,
        timestamp: tuple[int, int, str] | None,
        view: ReplicaView,
        semaphore: asyncio.Semaphore,
    ) -> tuple[str, set[Key], str | None, Key | None, bool]:
        async with semaphore:
            try:
                keys = await self._version_keys(peer, pid, start, stop, view)
                truncated = len(keys) >= VERSION_SCAN_BUDGET
                last_key = (
                    max(keys, key=lambda key: key.to_tag_bytes()) if keys else None
                )
                keys = tuple(
                    key
                    for key in keys
                    if self._version_matches(
                        key,
                        pid,
                        bucket_id,
                        self._local_store.bucket_shift,
                        start,
                        stop,
                        after,
                        namespace,
                        timestamp,
                    )
                )
                if not keys:
                    return peer, set(), None, last_key, truncated
            except TimeoutError:
                return peer, set(), "timeout", None, False
            except (
                OSError,
                AntiEntropyRejectError,
                ProtocolError,
                ResponseError,
                ValueError,
            ):
                return peer, set(), "unknown", None, False

        return peer, set(keys), None, last_key, truncated

    async def _version_keys(
        self, peer: str, pid: int, start: Key, stop: Key, view: ReplicaView
    ) -> tuple[Key, ...]:
        if peer == self._node_id:
            return tuple(
                await self._local_store.keys(
                    start,
                    stop,
                    VERSION_SCAN_BUDGET,
                )
            )

        request = KeysRequest(
            Scope((pid,), view.hash((pid,)), self._local_store.retention_versions),
            start,
            stop,
            VERSION_SCAN_BUDGET,
        )
        async with asyncio.timeout(PEER_TIMEOUT):
            data = await self._caller.rpc(peer, "ae.keys", request)

        return KeysResponse.from_dict(data).keys

    @staticmethod
    def _version_matches(
        key: Key,
        pid: int,
        bucket_id: int,
        bucket_shift: int,
        start: Key,
        stop: Key,
        after: Key | None,
        namespace: str | None,
        timestamp: tuple[int, int, str] | None,
    ) -> bool:
        key_bytes = key.to_tag_bytes()
        return (
            key.pid.value == pid
            and key.ts.wall_ms >> bucket_shift == bucket_id
            and key_bytes >= start.to_tag_bytes()
            and key_bytes < stop.to_tag_bytes()
            and (after is None or key_bytes > after.to_tag_bytes())
            and (namespace is None or key.address.namespace == namespace.encode())
            and (
                timestamp is None
                or (key.ts.wall_ms, key.ts.counter, key.ts.node_id) == timestamp
            )
        )

    @staticmethod
    def _validate_pid(pid: int, view: ReplicaView) -> None:
        if pid >= len(view.replicas):
            raise ValueError(f"unknown partition: {pid}")

    async def _observe_bucket_page(
        self,
        peer: str,
        pid: int,
        cursor: int | None,
        limit: int,
        view: ReplicaView,
        semaphore: asyncio.Semaphore,
    ) -> tuple[str, Mapping[int, bytes], str | None]:
        async with semaphore:
            if peer == self._node_id:
                cells = await self._local_store.list_buckets(
                    pid, cursor, limit, reverse=True
                )
                return peer, {bucket: cell.to_bytes() for bucket, cell in cells}, None

            request = PeerBucketsRequest(
                Scope(
                    (pid,),
                    view.hash((pid,)),
                    self._local_store.retention_versions,
                ),
                cursor,
                limit,
                reverse=True,
            )
            try:
                async with asyncio.timeout(PEER_TIMEOUT):
                    data = await self._caller.rpc(peer, "ae.buckets", request)
                response = PeerBucketsResponse.from_dict(data)
            except TimeoutError:
                return peer, {}, "timeout"
            except (
                OSError,
                AntiEntropyRejectError,
                ProtocolError,
                ResponseError,
                ValueError,
            ):
                return peer, {}, "unknown"

        return peer, dict(response.cells), None

    async def _observe_bucket(
        self,
        peer: str,
        pid: int,
        bucket_id: int,
        view: ReplicaView,
        semaphore: asyncio.Semaphore,
    ) -> tuple[str, bytes | None, str | None]:
        async with semaphore:
            after = None if bucket_id == 0 else bucket_id - 1
            if peer == self._node_id:
                cells = await self._local_store.list_buckets(pid, after, 1)
                cell = (
                    cells[0][1].to_bytes()
                    if cells and cells[0][0] == bucket_id
                    else None
                )
                return peer, cell, None

            request = PeerBucketsRequest(
                Scope(
                    (pid,),
                    view.hash((pid,)),
                    self._local_store.retention_versions,
                ),
                after,
                1,
            )
            try:
                async with asyncio.timeout(PEER_TIMEOUT):
                    data = await self._caller.rpc(peer, "ae.buckets", request)
                response = PeerBucketsResponse.from_dict(data)
            except TimeoutError:
                return peer, None, "timeout"
            except (
                OSError,
                AntiEntropyRejectError,
                ProtocolError,
                ResponseError,
                ValueError,
            ):
                return peer, None, "unknown"

        cell = (
            response.cells[0][1]
            if response.cells and response.cells[0][0] == bucket_id
            else None
        )
        return peer, cell, None

    def _ready_view(self) -> ReplicaView:
        view = self._tracker.view
        if view is None:
            raise AntiEntropyRejectError(
                AntiEntropyRejectError.NOT_READY, "ae view is not available"
            )

        return view

    @staticmethod
    def _bounds(request: PartitionsRequest, total: int) -> tuple[int, int]:
        first = 0 if request.first is None else request.first
        last = total - 1 if request.last is None else request.last

        if first > last or last >= total:
            raise ValueError(f"partition range must be within [0, {total - 1}]")

        return first, last

    async def _validate_owner(self, node_id: str | None) -> None:
        if node_id is None:
            return

        topology = await self._topology.snapshot()
        if topology.registry.get(node_id) is None:
            raise ValueError(f"unknown node: {node_id}")

    async def _list(
        self, request: PartitionsRequest, first: int, last: int, view
    ) -> PartitionsPage:
        start = max(first, 0 if request.cursor is None else request.cursor + 1)
        cursor = None if start > last else start - 1
        scanned = 0
        incomplete = False
        entries: list[PartitionRoots] = []
        semaphore = asyncio.Semaphore(PEER_CONCURRENCY)
        deadline = asyncio.get_running_loop().time() + PAGE_TIMEOUT

        while cursor is not None and cursor < last and scanned < SCAN_BUDGET:
            batch = list(
                range(
                    cursor + 1,
                    min(last + 1, cursor + 1 + min(SCAN_BATCH, SCAN_BUDGET - scanned)),
                )
            )
            observations, timed_out = await self._inspect_batch(
                batch, request, view, semaphore, deadline
            )

            for pid in batch:
                cursor = pid
                scanned += 1
                entry = observations.get(pid)
                if entry is None:
                    continue

                incomplete |= any(item.error is not None for item in entry.replicas)
                if request.all or _has_data(entry):
                    entries.append(entry)
                    if len(entries) >= request.limit:
                        break

            if len(entries) >= request.limit:
                break
            if timed_out:
                incomplete = True
                break

        next_cursor = cursor if cursor is not None and cursor < last else None
        return PartitionsPage(
            observer=self._node_id,
            partitions=tuple(entries),
            cursor=next_cursor,
            scanned=scanned,
            incomplete=incomplete,
            partition_count=len(view.replicas),
        )

    async def _inspect_batch(
        self,
        batch: list[int],
        request: PartitionsRequest,
        view,
        semaphore: asyncio.Semaphore,
        deadline: float,
    ) -> tuple[dict[int, PartitionRoots], bool]:
        candidates = self._owned_pids(batch, request.owned, view)
        remaining = deadline - asyncio.get_running_loop().time()

        if remaining <= 0:
            return _unknown_partitions(candidates, view, "timeout"), True

        try:
            async with asyncio.timeout(remaining):
                observations = await self._inspect(candidates, view, semaphore)
        except TimeoutError:
            return _unknown_partitions(candidates, view, "timeout"), True

        return observations, False

    @staticmethod
    def _owned_pids(pids: list[int], owned: str | None, view) -> list[int]:
        if owned is None:
            return pids
        return [pid for pid in pids if owned in view.replicas[pid]]

    async def _inspect(
        self, pids: tuple[int, ...] | list[int], view, semaphore: asyncio.Semaphore
    ) -> dict[int, PartitionRoots]:
        grouped: dict[tuple[str, ...], list[int]] = defaultdict(list)
        for pid in pids:
            grouped[view.replicas[pid]].append(pid)

        group_semaphore = asyncio.Semaphore(PEER_CONCURRENCY)
        groups = list(grouped.items())
        group_results = await asyncio.gather(
            *(
                self._inspect_group(
                    replicas, group_pids, view, semaphore, group_semaphore
                )
                for replicas, group_pids in groups
            )
        )
        results: dict[int, PartitionRoots] = {}

        for (replicas, group_pids), peer_results in zip(
            groups, group_results, strict=True
        ):
            roots_by_peer = {peer: roots for peer, roots, _ in peer_results}
            errors_by_peer = {peer: error for peer, _, error in peer_results}

            for pid in group_pids:
                observations = tuple(
                    ReplicaRoot(
                        peer,
                        _root_for(peer, pid, roots_by_peer, errors_by_peer),
                        errors_by_peer[peer],
                    )
                    for peer in replicas
                )
                results[pid] = PartitionRoots(pid, observations)

        return results

    async def _inspect_group(
        self,
        replicas: tuple[str, ...],
        pids: list[int],
        view,
        peer_semaphore: asyncio.Semaphore,
        group_semaphore: asyncio.Semaphore,
    ) -> list[tuple[str, Mapping[int, bytes], str | None]]:
        async with group_semaphore:
            return await asyncio.gather(
                *(self._observe(peer, pids, view, peer_semaphore) for peer in replicas)
            )

    async def _observe(
        self, peer: str, pids: list[int], view, semaphore: asyncio.Semaphore
    ) -> tuple[str, Mapping[int, bytes], str | None]:
        async with semaphore:
            if peer == self._node_id:
                roots = await self._local_store.roots(pids)
                return peer, {pid: cell.to_bytes() for pid, cell in roots.items()}, None

            request = RootsRequest(
                Scope(
                    tuple(pids),
                    view.hash(pids),
                    self._local_store.retention_versions,
                ),
                tuple(_EMPTY_CELL for _ in pids),
            )
            try:
                async with asyncio.timeout(PEER_TIMEOUT):
                    data = await self._caller.rpc(peer, "ae.roots", request)
                response = RootsResponse.from_dict(data)
            except TimeoutError:
                return peer, {}, "timeout"
            except (
                OSError,
                AntiEntropyRejectError,
                ProtocolError,
                ResponseError,
                ValueError,
            ):
                return peer, {}, "unknown"

        return peer, dict(response.diffs), None


def _has_data(entry: PartitionRoots) -> bool:
    return any(replica.empty is False for replica in entry.replicas)


def _unknown_partitions(pids: list[int], view, error: str) -> dict[int, PartitionRoots]:
    return {pid: _unknown_partition(pid, view.replicas[pid], error) for pid in pids}


def _unknown_partition(pid: int, peers: tuple[str, ...], error: str) -> PartitionRoots:
    return PartitionRoots(
        pid,
        tuple(ReplicaRoot(peer, None, error) for peer in peers),
    )


def _root_for(
    peer: str,
    pid: int,
    roots: dict[str, Mapping[int, bytes]],
    errors: dict[str, str | None],
) -> bytes | None:
    if errors[peer] is not None:
        return None

    return roots[peer].get(pid, _EMPTY_CELL)


def _maximum_key(pid: int) -> Key:
    node_id = "\U0010ffff" * (MAX_NODE_ID_LEN_BYTES // 4) + "\uffff"
    address = Address(
        b"\xff" * MAX_KEY_LEN,
        b"\xff" * MAX_NAMESPACE_LEN,
    )

    return Key(Pid(pid), address, HLCTimestamp((1 << 64) - 1, (1 << 16) - 1, node_id))
