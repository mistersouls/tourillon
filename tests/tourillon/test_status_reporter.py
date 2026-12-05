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

from typing import Any

import pytest

from tests.helpers.status import make_node_status
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.state import NodeState
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.services.status import NodeStatusReporter, _intervals
from tourillon.core.spaces.hashspace import HashSpace
from tourlib.models.status import Failure, ReplicaStatus, RingStatus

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
