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

from collections.abc import Callable
from dataclasses import replace
from typing import Any
from unittest.mock import Mock

import pytest

from tests.helpers.status import make_node_status
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.state import NodeState
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.probe.detector import PeerFailureDetector, PeerStatus
from tourillon.core.services.status import NodeStatusReporter, _intervals
from tourillon.core.spaces.hashspace import HashSpace
from tourlib.models.members import MemberEntry, NodeListRequest, ViewRequest
from tourlib.models.status import Failure, ReplicaStatus, RingStatus
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

pytestmark = pytest.mark.tourillon

_FAILED_AT = "2026-11-29T15:40:00+00:00"


class _Gossiper:
    def __init__(self, hot_failure: str | None = None) -> None:
        self._hot_failure = hot_failure

    def status(self) -> dict[str, Any]:
        return {
            "hot_running": True,
            "ae_running": False,
            "last_failures": {
                "hot": {"error": self._hot_failure, "at": _FAILED_AT},
                "ae": {"error": "ignored without a time", "at": None},
                "stop": {"error": None, "at": None},
            },
            "stats": {
                "ae_cycles_total": 46,
                "ae_diverged": 1,
                "last_ae_peer": "node-b",
                "last_ae_at": "2026-11-29T15:47:38+00:00",
                "bootstrap_ok_total": 1,
                "bootstrap_err_total": 0,
            },
        }


class _Reconciler:
    def status(self) -> ReplicaStatus:
        return make_node_status().replica


def _member(node_id: str, tokens: tuple[str, ...], phase: MemberPhase) -> Member:
    return Member(
        node_id=node_id,
        peer_address=f"{node_id}:9000",
        epoch=3,
        phase=phase,
        tokens=tokens,
    )


@pytest.fixture
async def topologymgr() -> TopologyManager:
    topologymgr = TopologyManager()
    for member in (
        _member("node-a", ("0x0", "0x40"), MemberPhase.READY),
        _member("node-b", ("0x80",), MemberPhase.READY),
        _member("node-c", ("0xc0",), MemberPhase.DRAINING),
    ):
        await topologymgr.apply_member(member)
    return topologymgr


def _reporter(
    node_id: str,
    topologymgr: TopologyManager,
    replication_factor: int = 1,
    gossiper: _Gossiper | None = None,
    phase: MemberPhase = MemberPhase.READY,
    failure_detector: Callable[[str], PeerFailureDetector | None] = lambda _: None,
) -> NodeStatusReporter:
    async def load_state() -> NodeState:
        return NodeState(node_id=node_id, phase=phase, epoch=3)

    return NodeStatusReporter(
        node_id=node_id,
        address=f"{node_id}:9000",
        load_state=load_state,
        gossiper=gossiper or _Gossiper(),  # type: ignore[arg-type]
        reconciler=_Reconciler(),  # type: ignore[arg-type]
        partitioner=Partitioner(hashspace=HashSpace(bits=8), pshift=4, gshift=1),
        topologymgr=topologymgr,
        replication_factor=replication_factor,
        failure_detector=failure_detector,
    )


async def test_member_pages_use_registry_order_by_id_and_only_observe_returned_peers(
    topologymgr: TopologyManager,
) -> None:
    await topologymgr.apply_member(_member("node-0", (), MemberPhase.IDLE))
    detector = Mock(spec=PeerFailureDetector)
    detector.status.return_value = PeerStatus.SUSPECT
    lookup = Mock(side_effect={"node-0": None, "node-b": detector, "node-c": None}.get)
    reporter = _reporter("node-a", topologymgr, failure_detector=lookup)

    first = await reporter.list_members(NodeListRequest(limit=2))

    assert first.observer == "node-a"
    assert first.members == (
        MemberEntry("node-0", "node-0:9000", "IDLE", "UNKNOWN", 3),
        MemberEntry("node-a", "node-a:9000", "READY", None, 3),
    )
    assert first.cursor == "node-a"
    lookup.assert_called_once_with("node-0")

    last = await reporter.list_members(NodeListRequest(2, first.cursor))

    assert last.members == (
        MemberEntry("node-b", "node-b:9000", "READY", "SUSPECT", 3),
        MemberEntry("node-c", "node-c:9000", "DRAINING", "UNKNOWN", 3),
    )
    assert last.cursor is None

    empty = await reporter.list_members(NodeListRequest(2, "node-z"))
    assert empty.members == () and empty.cursor is None


async def test_node_info_uses_persisted_identity_for_unpublished_node(
    topologymgr: TopologyManager,
) -> None:
    reporter = _reporter("node-a", topologymgr, phase=MemberPhase.IDLE)

    info = await reporter.info()

    assert (info.node_id, info.address, info.phase, info.epoch) == (
        "node-a",
        "node-a:9000",
        "IDLE",
        3,
    )


async def test_membership_view_reads_propagated_fields_and_normalizes_tokens(
    topologymgr: TopologyManager,
) -> None:
    lookup = Mock()
    reporter = _reporter("observer", topologymgr, failure_detector=lookup)
    member = _member("idle", ("0x0001", "0Xff"), MemberPhase.IDLE)
    await topologymgr.apply_member(member)

    first = await reporter.membership_view(ViewRequest(None, 1))
    (idle,) = first.members
    assert (first.observer, idle.node_id, idle.address, idle.phase, idle.epoch) == (
        "observer",
        "idle",
        "idle:9000",
        "IDLE",
        3,
    )
    assert first.next_id == "node-a"
    rest = await reporter.membership_view(ViewRequest(first.next_id, 3))
    assert [m.node_id for m in rest.members] == ["node-a", "node-b", "node-c"]
    assert rest.next_id is None

    await topologymgr.apply_member(replace(member, tokens=("FF", "1"), epoch=4))
    again = await reporter.membership_view(ViewRequest("idle", 1))
    assert again.members[0].token_digest == idle.token_digest
    await topologymgr.apply_member(replace(member, tokens=("fe", "1"), epoch=5))
    changed = await reporter.membership_view(ViewRequest("idle", 1))
    assert changed.members[0].token_digest != idle.token_digest
    assert changed.next_id == first.next_id
    lookup.assert_not_called()


async def test_vnode_pages_preserve_token_width_and_arcs_across_page_boundaries() -> (
    None
):
    topology = TopologyManager()
    reporter = _reporter("node-a", topology)
    assert await reporter.vnodes(VNodesRequest()) == VNodesPage("node-a", (), None)
    await topology.apply_member(_member("node-b", ("0xf0",), MemberPhase.READY))
    single = await reporter.vnodes(VNodesRequest())
    assert single.vnodes == (VNodeEntry(f"0x{240:032x}", "node-b", 0, 15, 16),)

    await topology.apply_member(
        _member("node-a", ("0x21", "0x22"), MemberPhase.JOINING)
    )
    await topology.apply_member(_member("outside", ("0x12",), MemberPhase.IDLE))
    first = await reporter.vnodes(VNodesRequest(limit=2))
    assert first == VNodesPage(
        "node-a",
        (
            VNodeEntry("0x00000000000000000000000000000021", "node-a", 15, 1, 3),
            VNodeEntry("0x00000000000000000000000000000022", "node-a", None, None, 0),
        ),
        2,
    )

    last = await reporter.vnodes(VNodesRequest(2, first.cursor))
    assert last == VNodesPage(
        "node-a", (VNodeEntry(f"0x{240:032x}", "node-b", 2, 14, 13),), None
    )


async def test_status_reports_identity_replicated_pids_and_counters(
    topologymgr: TopologyManager,
) -> None:
    gossiper = _Gossiper(hot_failure="peer unreachable")

    report = await _reporter("node-a", topologymgr, gossiper=gossiper).status()

    assert (report.node_id, report.address) == ("node-a", "node-a:9000")
    assert (report.phase, report.epoch) == ("READY", 3)
    assert report.ring == RingStatus(
        total_partitions=16,
        replicated_partitions=12,
        vnode_ranges=2,
        pid_ranges=((0, 3), (8, 15)),
    )
    assert report.ring.replicated_percent == 75.0
    assert report.gossip.members == 3
    assert (report.gossip.hot_running, report.gossip.ae_running) == (True, False)
    assert report.gossip.last_hot_failure == Failure("peer unreachable", _FAILED_AT)
    assert report.gossip.last_ae_failure is None
    assert report.gossip.last_stop_failure is None
    assert report.replica == make_node_status().replica


async def test_replicated_pids_include_non_head_replicas(
    topologymgr: TopologyManager,
) -> None:
    report = await _reporter("node-b", topologymgr, replication_factor=2).status()

    assert report.ring.pid_ranges == ((0, 15),)
    assert report.ring.replicated_partitions == 16
    assert report.ring.vnode_ranges == 1


async def test_draining_node_keeps_its_vnodes_but_replicates_nothing(
    topologymgr: TopologyManager,
) -> None:
    report = await _reporter("node-c", topologymgr, phase=MemberPhase.DRAINING).status()

    assert report.phase == "DRAINING"
    assert report.ring.vnode_ranges == 1
    assert report.ring.pid_ranges == ()
    assert report.ring.replicated_partitions == 0


async def test_unpublished_idle_node_reports_its_persisted_identity(
    topologymgr: TopologyManager,
) -> None:
    report = await _reporter("node-z", topologymgr, phase=MemberPhase.IDLE).status()

    assert (report.node_id, report.address) == ("node-z", "node-z:9000")
    assert (report.phase, report.epoch) == ("IDLE", 3)
    assert report.ring == RingStatus(
        total_partitions=16, replicated_partitions=0, vnode_ranges=0, pid_ranges=()
    )
    assert report.gossip.members == 3


async def test_status_fails_when_the_node_state_cannot_be_loaded(
    topologymgr: TopologyManager,
) -> None:
    async def load_state() -> NodeState:
        raise FileNotFoundError("state.toml")

    reporter = _reporter("node-a", topologymgr)
    reporter._load_state = load_state

    with pytest.raises(FileNotFoundError, match="state.toml"):
        await reporter.status()


@pytest.mark.parametrize(
    ("pids", "expected"),
    [
        ([], ()),
        ([4], ((4, 4),)),
        ([0, 1, 2, 5, 7, 8], ((0, 2), (5, 5), (7, 8))),
    ],
)
def test_intervals_merge_consecutive_partition_ids(
    pids: list[int], expected: tuple[tuple[int, int], ...]
) -> None:
    assert _intervals(pids) == expected
