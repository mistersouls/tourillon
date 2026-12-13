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

import subprocess
import sys
from types import SimpleNamespace

import pytest

import tourillon.bootstrap.handlers.diag as handlers
from tests.helpers import make_envelope
from tourillon.bootstrap.deps import client_dispatcher, peer_dispatcher
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.manager import Manager
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.partition.placement import SimplePlacementStrategy
from tourillon.core.spaces.hashspace import HashSpace
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import Envelope
from tourlib.models.explain import ExplainReport, ExplainRequest
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon


def test_explain_is_registered_only_on_peer_dispatcher() -> None:
    assert peer_dispatcher().lookup("kvdiag.explain") is handlers.explain
    assert client_dispatcher().lookup("kvdiag.explain") is None
    assert peer_dispatcher().lookup("kv.explain") is None
    assert client_dispatcher().lookup("kv.explain") is None


def test_handler_scan_registers_diagnostics_once() -> None:
    code = """
import sys
from tourillon.bootstrap.deps import peer_dispatcher
from tourlib.helpers import scan
import tourillon.bootstrap.handlers
assert "tourillon.bootstrap.handlers.diag" not in sys.modules
@scan("tourillon.bootstrap.handlers")
def start():
    pass
start()
start()
assert peer_dispatcher().lookup("kvdiag.explain") is not None
assert peer_dispatcher().lookup("aediag.run") is not None
"""
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("kind", "handler"),
    [
        ("aediag.run", handlers.run),
        ("aediag.partitions", handlers.partitions),
        ("aediag.partition", handlers.partition),
        ("aediag.buckets", handlers.inspect_buckets),
        ("aediag.bucket", handlers.inspect_bucket),
        ("aediag.versions", handlers.inspect_versions),
        ("aediag.version", handlers.inspect_version),
    ],
)
def test_diagnostics_are_registered_only_on_peer_dispatcher(kind, handler) -> None:
    assert peer_dispatcher().lookup(kind) is handler
    assert client_dispatcher().lookup(kind) is None


class _Pool:
    def failure_detector(self, node_id: str) -> None:
        return None


async def _manager() -> Manager:
    manager = Manager.__new__(Manager)
    manager._config = SimpleNamespace(node=SimpleNamespace(id="A"))
    manager._topologymgr = TopologyManager()
    manager._peer_pool = _Pool()
    manager._placement_strategy = SimplePlacementStrategy(
        3,
        manager._topologymgr,
        Partitioner(hashspace=HashSpace(bits=128), pshift=17, gshift=2),
        manager._peer_pool,
    )
    manager._serializer = MsgPackSerializer()
    return manager


async def test_explain_uses_local_snapshot_and_reports_missing_detector() -> None:
    manager = await _manager()
    for member in (
        Member("A", "a:1", 1, MemberPhase.READY, ("1",)),
        Member("B", "b:1", 1, MemberPhase.PAUSED, ("2",)),
        Member("C", "c:1", 1, MemberPhase.JOINING, ("3",)),
    ):
        await manager._topologymgr.apply_member(member)

    request = ExplainRequest(b"namespace", b"key")
    result = await manager.explain(request)
    expected = await manager._placement_strategy.preference_list(
        Address(namespace=request.namespace, key=request.key)
    )
    assert result.partition == expected.placement.partition.pid
    assert [entry.node_id for entry in result.preferences] == [
        entry.node_id for entry in expected.preferences
    ]
    assert {item.node_id: item.probe for item in result.preferences} == {
        "A": None,
        "B": "UNKNOWN",
    }
    assert result.replication_factor == 3


async def test_explain_rejects_empty_ring() -> None:
    manager = await _manager()
    with pytest.raises(ValueError, match="ring is empty"):
        await manager.explain(ExplainRequest(b"n", b"k"))


async def test_explain_reports_incomplete_when_no_member_is_eligible() -> None:
    manager = await _manager()
    await manager._topologymgr.apply_member(
        Member("B", "b:1", 1, MemberPhase.JOINING, ("1",))
    )
    report = await manager.explain(ExplainRequest(b"n", b"k"))
    assert report.preferences == ()
    assert report.replication_factor == 3


async def test_explain_handler_accepts_and_rejects(monkeypatch) -> None:
    manager = await _manager()
    await manager._topologymgr.apply_member(
        Member("A", "a:1", 1, MemberPhase.READY, ("1",))
    )
    monkeypatch.setattr(handlers, "get_manager", lambda: manager)
    request = make_envelope(
        kind="kvdiag.explain",
        payload=manager.serializer.encode({"namespace": b"n", "key": b"k"}),
    )
    responses = [item async for item in handlers.explain(request)]
    assert responses[0].kind == "kvdiag.explain.accept"
    assert responses[0].correlation_id == request.correlation_id
    assert (
        ExplainReport.from_dict(
            manager.serializer.decode(responses[0].payload)
        ).observer
        == "A"
    )

    malformed = make_envelope(
        kind="kvdiag.explain", payload=manager.serializer.encode({"namespace": b"n"})
    )
    responses = [item async for item in handlers.explain(malformed)]
    assert responses[0].kind == "kvdiag.explain.reject"
    assert "malformed" in manager.serializer.decode(responses[0].payload)["message"]

    empty = await _manager()
    monkeypatch.setattr(handlers, "get_manager", lambda: empty)
    responses = [item async for item in handlers.explain(request)]
    assert responses[0].kind == "kvdiag.explain.reject"
    assert "ring is empty" in manager.serializer.decode(responses[0].payload)["message"]

    fire_and_forget = make_envelope(
        kind="kvdiag.explain", payload=request.payload, mode=Envelope.MODE_FNF
    )
    assert [item async for item in handlers.explain(fire_and_forget)] == []


@pytest.mark.parametrize(
    "payload",
    [
        {"namespace": b"n"},
        {"namespace": "n", "key": b"k"},
        {"namespace": b"n", "key": b"k", "extra": 1},
        {"namespace": b"n", "key": b"x" * 256},
    ],
)
def test_explain_request_is_strict(payload) -> None:
    with pytest.raises((TypeError, ValueError)):
        ExplainRequest.from_dict(payload)
