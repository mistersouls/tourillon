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
import hashlib
from collections.abc import Awaitable, Callable, Iterable
from heapq import nsmallest
from operator import attrgetter
from typing import Any

from tourillon.core.ae.reconciler import AeReconciler
from tourillon.core.ae.view import build_view
from tourillon.core.gossip.gossiper import Gossiper
from tourillon.core.gossip.topology import Topology, TopologyManager
from tourillon.core.models.member import Member
from tourillon.core.models.state import NodeState
from tourillon.core.partition.partitioner import Partitioner, PartitionRange
from tourillon.core.probe.detector import PeerFailureDetector
from tourlib.models.members import MemberEntry, NodeListPage, NodeListRequest
from tourlib.models.membership_view import MemberView, ViewPage, ViewRequest
from tourlib.models.status import Failure, GossipStatus, NodeStatus, RingStatus
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest


class NodeStatusReporter:
    """Report the state of this node only, from its local view and counters.

    Identity comes from the persisted node state rather than the membership
    registry: a node that has not published itself yet, such as an IDLE node
    waiting for a join, still reports its own phase and epoch.
    """

    def __init__(
        self,
        node_id: str,
        address: str,
        load_state: Callable[[], Awaitable[NodeState]],
        gossiper: Gossiper,
        reconciler: AeReconciler,
        partitioner: Partitioner,
        topologymgr: TopologyManager,
        replication_factor: int,
        failure_detector: Callable[[str], PeerFailureDetector | None],
    ) -> None:
        self._node_id = node_id
        self._address = address
        self._load_state = load_state
        self._gossiper = gossiper
        self._reconciler = reconciler
        self._partitioner = partitioner
        self._topologymgr = topologymgr
        self._rf = replication_factor
        self._failure_detector = failure_detector

    async def status(self) -> NodeStatus:
        state = await self._load_state()
        topology = await self._topologymgr.snapshot()
        ring = await asyncio.to_thread(self._ring, topology)

        return NodeStatus(
            observed_at=NodeStatus.now_iso(),
            node_id=self._node_id,
            address=self._address,
            phase=state.phase.value.upper(),
            epoch=state.epoch,
            ring=ring,
            gossip=self._gossip(len(topology.registry)),
            replica=self._reconciler.status(),
        )

    async def list_members(self, request: NodeListRequest) -> NodeListPage:
        topology = await self._topologymgr.snapshot()
        candidates = (
            member
            for member in topology.registry
            if request.cursor is None or member.node_id > request.cursor
        )
        page = nsmallest(request.limit + 1, candidates, key=attrgetter("node_id"))
        members = tuple(self._member_entry(member) for member in page[: request.limit])
        cursor = members[-1].node_id if len(page) > request.limit else None

        return NodeListPage(self._node_id, members, cursor)

    def _member_entry(self, member: Member) -> MemberEntry:
        probe = None

        if member.node_id != self._node_id:
            detector = self._failure_detector(member.node_id)
            probe = detector.status().name if detector is not None else "UNKNOWN"

        return MemberEntry(
            member.node_id, member.peer_address, member.phase.name, probe, member.epoch
        )

    async def vnodes(self, request: VNodesRequest) -> VNodesPage:
        ring = await self._topologymgr.ring_snapshot()
        start = request.cursor or 0
        stop = start + request.limit
        entries = tuple(
            self._vnode_entry(item)
            for item in self._partitioner.ranges_for(ring, start=start, stop=stop)
        )

        return VNodesPage(self._node_id, entries, stop if stop < len(ring) else None)

    async def membership_view(self, request: ViewRequest) -> ViewPage:
        members, next_id = await self._topologymgr.member_window(
            request.start, request.limit
        )

        return ViewPage(self._node_id, tuple(_member_view(m) for m in members), next_id)

    def _vnode_entry(self, item: PartitionRange) -> VNodeEntry:
        count = self._partitioner.arc_count(item.arc)
        total = self._partitioner.total_partitions
        first = last = None

        if count == total:
            first, last = 0, total - 1
        elif item.arc is not None:
            before, last = item.arc
            first = (before + 1) % total

        return VNodeEntry(
            f"0x{item.owner.token:032x}", item.owner.node_id, first, last, count
        )

    def _ring(self, topology: Topology) -> RingStatus:
        """Count the partitions whose replica set includes this node, in any rank."""
        view = build_view(self._node_id, topology, self._partitioner, self._rf)
        pid_ranges = _intervals(
            pid
            for pid, replicas in enumerate(view.replicas)
            if self._node_id in replicas
        )

        return RingStatus(
            total_partitions=self._partitioner.total_partitions,
            replicated_partitions=sum(last - first + 1 for first, last in pid_ranges),
            vnode_ranges=sum(
                1 for vnode in topology.ring if vnode.node_id == self._node_id
            ),
            pid_ranges=pid_ranges,
        )

    def _gossip(self, members: int) -> GossipStatus:
        snapshot = self._gossiper.status()
        stats = snapshot["stats"]
        failures = snapshot["last_failures"]

        return GossipStatus(
            members=members,
            hot_running=snapshot["hot_running"],
            ae_running=snapshot["ae_running"],
            ae_cycles=stats["ae_cycles_total"],
            ae_diverged=stats["ae_diverged"],
            last_ae_peer=stats["last_ae_peer"],
            last_ae_at=stats["last_ae_at"],
            bootstrap_ok=stats["bootstrap_ok_total"],
            bootstrap_err=stats["bootstrap_err_total"],
            last_hot_failure=_failure(failures["hot"]),
            last_ae_failure=_failure(failures["ae"]),
            last_stop_failure=_failure(failures["stop"]),
        )


def _member_view(member: Member) -> MemberView:
    # Compare token assignments, not gossip list order or the spelling of hex values.
    digest = hashlib.sha256()

    for token in sorted(int(value, 16) for value in member.tokens):
        digest.update(token.to_bytes(16, "big"))

    return MemberView(
        member.node_id,
        member.peer_address,
        member.phase.name,
        member.epoch,
        digest.digest(),
    )


def _intervals(pids: Iterable[int]) -> tuple[tuple[int, int], ...]:
    """Merge ascending partition ids into inclusive, disjoint intervals."""
    intervals: list[tuple[int, int]] = []

    for pid in pids:
        if intervals and pid == intervals[-1][1] + 1:
            intervals[-1] = (intervals[-1][0], pid)
        else:
            intervals.append((pid, pid))

    return tuple(intervals)


def _failure(record: dict[str, Any]) -> Failure | None:
    if not record["error"] or not record["at"]:
        return None

    return Failure(record["error"], record["at"])
