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
from tourillon.core.models.ae import RootsRequest, RootsResponse, Scope
from tourillon.core.peer.caller import Caller
from tourillon.core.storage.cell import DigestCell
from tourillon.core.storage.local import LocalStore
from tourlib.exceptions import ProtocolError, ResponseError
from tourlib.models.ae import (
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
)

SCAN_BUDGET = 4096
SCAN_BATCH = 32
PEER_CONCURRENCY = 8
PAGE_TIMEOUT = 15.0
PEER_TIMEOUT = 3.0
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
