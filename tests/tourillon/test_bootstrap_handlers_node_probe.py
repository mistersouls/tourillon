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

import pytest

import tourillon.bootstrap.handlers.membership as membership_handler
import tourillon.bootstrap.handlers.node as node_handler
import tourillon.bootstrap.handlers.probe as probe_handler
from tests.helpers.status import make_node_status
from tourillon.core.exceptions import DrainError, JoinError
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import Envelope, build_envelope
from tourlib.models.members import NodeListPage, NodeListRequest, ViewPage, ViewRequest
from tourlib.models.node import NodeInfo, NodeInfoRequest
from tourlib.models.status import StatusRequest
from tourlib.models.vnodes import VNodesPage, VNodesRequest


class _ManagerStub:
    def __init__(self) -> None:
        self.serializer = MsgPackSerializer()
        self.node_id = "node-local"
        self.join_calls: list[list[str]] = []
        self.drain_calls = 0

    async def status(self):
        return make_node_status(node_id=self.node_id)

    async def info(self) -> NodeInfo:
        return NodeInfo(self.node_id, "127.0.0.1:7001", "READY", 2)

    async def list_members(self, request: NodeListRequest) -> NodeListPage:
        assert request == NodeListRequest(limit=2, cursor="a")
        return NodeListPage(self.node_id, (), None)

    async def vnodes(self, request: VNodesRequest) -> VNodesPage:
        assert request == VNodesRequest(limit=2, cursor=1)
        return VNodesPage(self.node_id, (), None)

    async def membership_view(self, request: ViewRequest) -> ViewPage:
        assert request == ViewRequest("a", 2)
        return ViewPage(self.node_id, (), None)

    async def join(self, seeds: list[str]) -> None:
        self.join_calls.append(seeds)

    async def drain(self) -> None:
        self.drain_calls += 1


@pytest.mark.tourillon
@pytest.mark.parametrize(("start", "outcome"), [("a", "accept"), ("", "reject")])
async def test_membership_view_handler(
    monkeypatch: pytest.MonkeyPatch, start: str, outcome: str
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(membership_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="membership.view",
        payload=manager.serializer.encode({"start": start, "limit": 2}),
        schema_id=manager.serializer.schema_id,
    )
    (response,) = [item async for item in membership_handler.member_view(request)]

    assert response.kind == f"membership.view.{outcome}"
    assert response.correlation_id == request.correlation_id
    payload = manager.serializer.decode(response.payload)
    if outcome == "accept":
        assert payload == {"observer": "node-local", "members": [], "next_id": None}
    else:
        assert "malformed membership.view payload" in payload["message"]


@pytest.mark.tourillon
@pytest.mark.parametrize(
    ("limit", "outcome"), [(2, "accept"), (129, "reject"), (True, "reject")]
)
async def test_vnodes_handler_limits_and_correlates_pages(
    monkeypatch: pytest.MonkeyPatch, limit: int, outcome: str
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(membership_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="membership.vnodes",
        payload=manager.serializer.encode({"limit": limit, "cursor": 1}),
        schema_id=manager.serializer.schema_id,
    )

    (response,) = [item async for item in membership_handler.vnodes(request)]

    assert response.kind == f"membership.vnodes.{outcome}"
    assert response.correlation_id == request.correlation_id
    payload = manager.serializer.decode(response.payload)
    if outcome == "accept":
        assert payload == {"observer": "node-local", "vnodes": [], "cursor": None}
    else:
        assert "malformed membership.vnodes payload" in payload["message"]


@pytest.mark.tourillon
@pytest.mark.parametrize(
    ("document", "outcome"),
    [
        ({"limit": 2, "cursor": "a"}, "accept"),
        ({"limit": True, "cursor": None}, "reject"),
        ({"limit": 129, "cursor": None}, "reject"),
        ({"limit": 1}, "reject"),
        ({"limit": 1, "cursor": ""}, "reject"),
    ],
)
async def test_node_list_returns_one_correlated_page_or_rejection(
    monkeypatch: pytest.MonkeyPatch, document: dict, outcome: str
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.list",
        payload=manager.serializer.encode(document),
        schema_id=manager.serializer.schema_id,
    )

    (response,) = [item async for item in node_handler.list_members(request)]

    assert response.kind == f"node.list.{outcome}"
    assert response.correlation_id == request.correlation_id
    payload = manager.serializer.decode(response.payload)
    if outcome == "accept":
        assert payload == {"observer": "node-local", "members": [], "cursor": None}
    else:
        assert "malformed node.list payload" in payload["message"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_node_handler_status_returns_local_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)

    request = build_envelope(
        kind="node.status",
        payload=manager.serializer.encode(StatusRequest().to_dict()),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.status(request)]

    assert len(responses) == 1
    assert responses[0].kind == "node.status.accept"
    assert manager.serializer.decode(responses[0].payload)["node_id"] == "node-local"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_node_handler_status_rejects_invalid_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.status",
        payload=manager.serializer.encode({"unexpected": True}),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.status(request)]

    assert len(responses) == 1
    assert responses[0].kind == "node.status.reject"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_node_handler_info_returns_local_identity_or_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.info",
        payload=manager.serializer.encode(NodeInfoRequest().to_dict()),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.info(request)]

    assert len(responses) == 1
    assert responses[0].kind == "node.info.accept"
    assert manager.serializer.decode(responses[0].payload) == {
        "node_id": "node-local",
        "address": "127.0.0.1:7001",
        "phase": "READY",
        "epoch": 2,
    }

    malformed = build_envelope(
        kind="node.info",
        payload=manager.serializer.encode({"unexpected": True}),
        schema_id=manager.serializer.schema_id,
    )
    (rejection,) = [item async for item in node_handler.info(malformed)]

    assert rejection.kind == "node.info.reject"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_node_handler_join_triggers_manager_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)

    request = build_envelope(
        kind="node.join",
        payload=manager.serializer.encode(
            {"seeds": ["seed-a", "seed-b"], "wait": False}
        ),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.join(request)]

    assert manager.join_calls == [["seed-a", "seed-b"]]
    assert responses[0].kind == "node.join.accept"
    assert manager.serializer.decode(responses[0].payload) == {"node_id": "node-local"}


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_node_handler_join_rejects_lifecycle_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class RejectingManager(_ManagerStub):
        async def join(self, seeds: list[str]) -> None:
            raise JoinError("Node is already ready")

    manager = RejectingManager()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.join",
        payload=manager.serializer.encode({"seeds": ["seed-a"], "wait": False}),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.join(request)]

    assert len(responses) == 1
    assert responses[0].kind == "node.join.reject"
    assert manager.serializer.decode(responses[0].payload)["message"] == (
        "Node is already ready"
    )


@pytest.mark.tourillon
@pytest.mark.parametrize(
    "payload",
    [
        [],
        {"seeds": "node-a", "wait": False},
        {"seeds": [1], "wait": False},
        {"seeds": [""], "wait": False},
        {"extra": 1},
        {"seeds": None},
    ],
)
async def test_node_join_rejects_invalid_payload(
    monkeypatch: pytest.MonkeyPatch, payload: object
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.join",
        payload=manager.serializer.encode(payload),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.join(request)]

    assert responses[0].kind == "node.join.reject"
    assert responses[0].correlation_id == request.correlation_id
    assert manager.serializer.decode(responses[0].payload)["message"]
    assert not manager.join_calls


@pytest.mark.tourillon
@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["accept", "reject", "malformed"])
async def test_node_handler_drain(
    monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    class DrainManager(_ManagerStub):
        async def drain(self) -> None:
            if outcome == "reject":
                raise DrainError("Cannot drain last node")
            await super().drain()

    manager = DrainManager()
    monkeypatch.setattr(node_handler, "get_manager", lambda: manager)
    request = build_envelope(
        kind="node.drain",
        payload=manager.serializer.encode(
            {"extra": 1} if outcome == "malformed" else {"wait": False}
        ),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in node_handler.drain(request)]
    assert len(responses) == 1
    expected = "accept" if outcome == "accept" else "reject"
    assert responses[0].kind == f"node.drain.{expected}"
    assert responses[0].correlation_id == request.correlation_id
    assert manager.drain_calls == (1 if outcome == "accept" else 0)
    payload = manager.serializer.decode(responses[0].payload)
    assert payload["node_id" if outcome == "accept" else "message"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_probe_handler_ping_replies_with_pong(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _ManagerStub()
    monkeypatch.setattr(probe_handler, "get_manager", lambda: manager)
    monkeypatch.setattr(probe_handler.time, "time", lambda: 1234.567)

    request = build_envelope(
        kind="probe.ping",
        payload=manager.serializer.encode({"timestamp_ms": 1000}),
        schema_id=manager.serializer.schema_id,
    )

    responses = [item async for item in probe_handler.ping(request)]

    assert len(responses) == 1
    response = responses[0]
    assert isinstance(response, Envelope)
    assert response.kind == "probe.pong"
    payload = manager.serializer.decode(response.payload)
    assert payload == {
        "node_id": "node-local",
        "timestamp_ms": 1000,
        "recv_ms": 1234567,
    }
