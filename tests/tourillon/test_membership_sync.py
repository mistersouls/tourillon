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

from collections.abc import AsyncIterator
from dataclasses import replace

import pytest

from tourillon.core.config import GossipConfig
from tourillon.core.gossip.gossiper import Gossiper, GossipStats
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.models.gossip import GossipDigest, GossipPing, GossipPush
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.peer.pool import PeerPool
from tourillon.core.services.gossip import GossipService
from tourillon.core.telemetry import build_noop_telemetry
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import Envelope, replay_envelope
from tourlib.exceptions import ProtocolError

pytestmark = pytest.mark.tourillon


def _member(node_id: str, epoch: int = 1) -> Member:
    return Member(
        node_id,
        f"{node_id}:7001",
        epoch,
        MemberPhase.READY,
        (f"{epoch:02x}",),
    )


class _DirectPeer:
    def __init__(
        self,
        node_id: str,
        topology: TopologyManager,
        serializer: MsgPackSerializer,
    ) -> None:
        self.node_id = node_id
        self.topology = topology
        self.serializer = serializer
        self.gossip = GossipService(node_id, topology)
        self.connected = False
        self.fail_push_after_apply = False
        self.malformed_delta = False
        self.request_error: Exception | None = None
        self.closed = False

    async def connect(self) -> None:
        self.connected = True

    async def close(self) -> None:
        self.closed = True
        self.connected = False

    async def request(self, request: Envelope) -> Envelope:
        if not self.connected:
            raise ConnectionError("not connected")

        if self.request_error is not None:
            raise self.request_error

        data = self.serializer.decode(request.payload)

        if request.kind == "gossip.ping":
            response = await self.gossip.pong(GossipPing.from_document(data))
            return self._reply(request, "gossip.pong", response)

        if request.kind == "gossip.push":
            response = await self.gossip.accept(GossipPush.from_document(data))
            envelope = self._reply(request, "gossip.push.accept", response)

            if self.fail_push_after_apply:
                raise ConnectionError("push acknowledgement lost")

            return envelope

        raise ProtocolError(f"unexpected request: {request.kind}")

    async def stream(self, request: Envelope) -> AsyncIterator[Envelope]:
        if self.malformed_delta:
            yield self._reply(request, "gossip.delta", ["invalid"])
            return

        data = self.serializer.decode(request.payload)
        async for page in self.gossip.delta(GossipDigest.from_document(data)):
            yield self._reply(request, "gossip.delta", page)

    def _reply(self, request: Envelope, kind: str, document: object) -> Envelope:
        return replay_envelope(
            kind=kind,
            request=request,
            payload=self.serializer.encode(document),
        )


def _gossiper(
    node_id: str,
    topology: TopologyManager,
    serializer: MsgPackSerializer,
) -> Gossiper:
    return Gossiper(
        node_id=node_id,
        config=GossipConfig(),
        stats=GossipStats(),
        topologymgr=topology,
        peer_pool=PeerPool.__new__(PeerPool),
        serializer=serializer,
        telemetry=build_noop_telemetry(),
    )


async def test_manual_sync_runs_targeted_gossip_in_both_directions() -> None:
    serializer = MsgPackSerializer()
    left, right = TopologyManager(), TopologyManager()
    local, remote = _member("left"), _member("right")
    await left.apply_member(local)
    await right.apply_member(remote)
    client = _DirectPeer("right", right, serializer)
    gossiper = _gossiper("left", left, serializer)

    report = await gossiper.sync_address("unlisted-peer:8001", client)

    assert client.closed
    assert (report.local, report.peer, report.address) == (
        "left",
        "right",
        "unlisted-peer:8001",
    )
    assert (report.exchange, report.verification) == ("completed", "matching")
    assert (report.local_updates, report.peer_updates) == (1, 1)
    assert (await left.snapshot()).registry.get("right") == remote
    assert (await right.snapshot()).registry.get("left") == local


async def test_manual_sync_is_idempotent_when_gossip_fingerprint_matches() -> None:
    serializer = MsgPackSerializer()
    left, right = TopologyManager(), TopologyManager()
    shared = _member("shared")
    await left.apply_member(shared)
    await right.apply_member(replace(shared, tokens=("0xabc",)))
    client = _DirectPeer("right", right, serializer)
    gossiper = _gossiper("left", left, serializer)

    report = await gossiper.sync_address("right:8001", client)

    assert (report.exchange, report.verification) == ("completed", "matching")
    assert (report.local_updates, report.peer_updates) == (0, 0)
    assert (await right.snapshot()).registry.get("shared").tokens == ("0xabc",)


async def test_manual_sync_reports_unavailable_peer_without_claiming_success() -> None:
    serializer = MsgPackSerializer()
    topology = TopologyManager()
    client = _DirectPeer("right", topology, serializer)
    client.request_error = ConnectionRefusedError("peer offline")
    gossiper = _gossiper("left", TopologyManager(), serializer)

    report = await gossiper.sync_address("right:8001", client)

    assert report.exchange == "failed"
    assert report.verification == "unknown"
    assert "offline" in report.error
    assert client.closed


async def test_lost_push_ack_is_incomplete_but_applied_updates_are_retained() -> None:
    serializer = MsgPackSerializer()
    left, right = TopologyManager(), TopologyManager()
    await left.apply_member(_member("left"))
    await right.apply_member(_member("right"))
    client = _DirectPeer("right", right, serializer)
    client.fail_push_after_apply = True
    gossiper = _gossiper("left", left, serializer)

    report = await gossiper.sync_address("right:8001", client)

    assert report.exchange == "incomplete"
    assert report.verification == "unknown"
    assert report.local_updates == 1
    assert report.peer_updates == 0
    assert len((await left.snapshot()).registry) == 2
    assert len((await right.snapshot()).registry) == 2


async def test_malformed_delta_is_reported_as_incomplete() -> None:
    serializer = MsgPackSerializer()
    left, right = TopologyManager(), TopologyManager()
    await left.apply_member(_member("left"))
    await right.apply_member(_member("right"))
    client = _DirectPeer("right", right, serializer)
    client.malformed_delta = True
    gossiper = _gossiper("left", left, serializer)

    report = await gossiper.sync_address("right:8001", client)

    assert report.exchange == "incomplete"
    assert report.verification == "unknown"
    assert "gossip delta must be a table" in report.error
    assert client.closed


async def test_targeted_gossip_does_not_change_random_background_peer_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tourillon.core.gossip import gossiper as gossiper_module

    topology = TopologyManager()
    peers = [_member("one"), _member("two")]
    await topology.merge_registry(peers)
    gossiper = Gossiper(
        node_id="local",
        config=GossipConfig(),
        stats=GossipStats(),
        topologymgr=topology,
        peer_pool=PeerPool.__new__(PeerPool),
        serializer=MsgPackSerializer(),
        telemetry=build_noop_telemetry(),
    )
    selected: list[str] = []

    async def record(peer: Member) -> None:
        selected.append(peer.node_id)

    monkeypatch.setattr(gossiper_module.random, "choice", lambda values: values[-1])
    monkeypatch.setattr(gossiper, "_ae_ping_pong", record)
    await gossiper._run_ae_cycle()

    assert selected == ["two"]
