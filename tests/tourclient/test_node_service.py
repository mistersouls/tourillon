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
import ssl
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import dataclass

import pytest

from tests.helpers import start_envelope_server
from tourclient.core.services.node import NodeService
from tourclient.core.services.registry import get_service
from tourclient.core.transport import Transport
from tourclient.exception import RequestRejectedError
from tourillon.core.transports.server import EnvelopeServer
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import Envelope, replay_envelope
from tourlib.exceptions import ResponseError, ResponseTimeoutError
from tourlib.models.members import MemberEntry, NodeListPage, NodeListRequest
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeCompleted,
    NodeFailed,
    NodeInfo,
    NodeOperationEvent,
    NodeProgress,
    NodeStage,
    NodeTransfer,
)

pytestmark = pytest.mark.tourctl  # tourclient ships with tourctl


@dataclass
class _Peer:
    server: EnvelopeServer
    transport: Transport
    node: NodeService
    requests: list[Envelope]
    replies: list[tuple[str, object]]


@pytest.fixture
async def peer(
    mtls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> AsyncIterator[_Peer]:
    server_ssl, client_ssl = mtls_contexts
    serializer = MsgPackSerializer()
    requests: list[Envelope] = []
    replies: list[tuple[str, object]] = []

    async def handle(request: Envelope) -> AsyncIterator[Envelope]:
        requests.append(request)

        for kind, document in replies:
            payload = (
                document if isinstance(document, bytes) else serializer.encode(document)
            )
            yield replay_envelope(request=request, kind=kind, payload=payload)

    server = await start_envelope_server(
        {
            "node.info": handle,
            "node.join": handle,
            "node.drain": handle,
            "node.list": handle,
        },
        server_ssl,
    )
    host, port = server.endpoint
    transport = Transport(f"{host}:{port}", client_ssl, serializer)

    try:
        node = get_service("node", "peer", transport=transport, serializer=serializer)
        assert isinstance(node, NodeService)
        yield _Peer(server, transport, node, requests, replies)
    finally:
        await transport.close()
        await server.stop()


async def test_info_requests_local_identity(peer: _Peer) -> None:
    info = NodeInfo("node-a", "node-a:7000", "READY", 4)
    peer.replies.append(("node.info.accept", info.to_dict()))

    assert await peer.node.info() == info
    (request,) = peer.requests
    assert request.kind == "node.info"
    assert MsgPackSerializer.decode(request.payload) == {}


@pytest.mark.parametrize(
    ("kind", "payload", "error", "message"),
    [
        (
            "node.info.reject",
            {"message": "unavailable"},
            RequestRejectedError,
            "unavailable",
        ),
        ("node.info.unknown", {}, ResponseError, "unexpected node.info response"),
        ("node.info.accept", {"node_id": "node-a"}, ResponseError, "invalid node.info"),
    ],
)
async def test_info_reports_rejected_or_invalid_replies(
    peer: _Peer, kind: str, payload: dict, error: type[Exception], message: str
) -> None:
    peer.replies.append((kind, payload))

    with pytest.raises(error, match=message):
        await peer.node.info()


async def test_list_requests_a_single_page_after_member_id(peer: _Peer) -> None:
    page = NodeListPage("b", (MemberEntry("b", "b:7000", "READY", None, 2),), "b")
    peer.replies.append(("node.list.accept", page.to_dict()))

    assert await peer.node.list_members(NodeListRequest(1, "a")) == page
    (request,) = peer.requests
    assert request.kind == "node.list"
    assert MsgPackSerializer.decode(request.payload) == {"cursor": "a", "limit": 1}


@pytest.mark.parametrize(
    ("kind", "payload", "error", "message"),
    [
        (
            "node.list.reject",
            {"message": "unavailable"},
            RequestRejectedError,
            "unavailable",
        ),
        ("node.status.accept", {}, ResponseError, "unexpected node.list response"),
        ("node.list.accept", {}, ResponseError, "invalid node.list response"),
    ],
)
async def test_list_reports_rejected_or_unexpected_replies(
    peer: _Peer, kind: str, payload: dict, error: type[Exception], message: str
) -> None:
    peer.replies.append((kind, payload))

    with pytest.raises(error, match=message):
        await peer.node.list_members(NodeListRequest())


@pytest.mark.parametrize(
    ("request_cursor", "ids", "next_cursor", "message"),
    [
        ("b", ("a",), None, "did not advance"),
        (None, ("a", "b"), None, "exceeded the requested limit"),
        (None, ("b", "a"), None, "ascending order"),
        (None, ("a", "a"), None, "unique IDs"),
        (None, ("a",), "b", "last member ID"),
        (None, (), "a", "last member ID"),
    ],
)
async def test_list_rejects_inconsistent_pages(
    peer: _Peer,
    request_cursor: str | None,
    ids: tuple[str, ...],
    next_cursor: str | None,
    message: str,
) -> None:
    members = [
        {
            "node_id": node,
            "address": f"{node}:7000",
            "phase": "READY",
            "probe": "ALIVE",
            "epoch": 1,
        }
        for node in ids
    ]
    peer.replies.append(
        (
            "node.list.accept",
            {"observer": "self", "members": members, "cursor": next_cursor},
        )
    )

    with pytest.raises(ResponseError, match=message):
        await peer.node.list_members(NodeListRequest(1, request_cursor))


async def test_join_sends_one_rpc_keeps_seeds_and_hides_heartbeats(
    peer: _Peer,
) -> None:
    peer.replies.extend(
        [
            ("node.join.accept", {"node_id": "node-a"}),
            ("node.join.heartbeat", {}),
            ("node.join.progress", {"stage": "joining", "bytes_transferred": None}),
            ("node.join.progress", {"stage": "sync_in", "bytes_transferred": None}),
            (
                "node.join.transfer",
                {
                    "direction": "received",
                    "bytes_transferred": 1024,
                    "elapsed_seconds": 10.0,
                    "idle_seconds": 0.0,
                },
            ),
            ("node.join.heartbeat", {}),
            (
                "node.join.progress",
                {"stage": "synced_in", "bytes_transferred": 1024},
            ),
            ("node.join.progress", {"stage": "ready", "bytes_transferred": None}),
            ("node.join.completed", {"node_id": "node-a"}),
        ]
    )
    expected = [
        NodeAccepted("node-a"),
        NodeProgress(NodeStage.JOINING),
        NodeProgress(NodeStage.SYNC_IN),
        NodeTransfer(
            direction="received",
            bytes_transferred=1024,
            elapsed_seconds=10.0,
            idle_seconds=0.0,
        ),
        NodeProgress(NodeStage.SYNCED_IN, 1024),
        NodeProgress(NodeStage.READY),
        NodeCompleted("node-a"),
    ]

    async with aclosing(
        peer.node.join(JoinRequest(("seed-b", "seed-a"), wait=True))
    ) as watch:
        assert [await anext(watch) for _ in expected] == expected
        (request,) = peer.requests
        assert request.correlation_id.bytes not in peer.transport._client._streams

        with pytest.raises(StopAsyncIteration):
            await anext(watch)

    assert request.kind == "node.join"
    assert request.mode == Envelope.MODE_RPC
    assert MsgPackSerializer.decode(request.payload) == {
        "seeds": ["seed-b", "seed-a"],
        "wait": True,
    }


async def test_drain_reports_failure_after_admission(peer: _Peer) -> None:
    peer.replies.extend(
        [
            ("node.drain.accept", {"node_id": "node-a"}),
            ("node.drain.failed", {"message": "not drained"}),
        ]
    )

    async with aclosing(peer.node.drain(DrainRequest(wait=True))) as watch:
        assert [event async for event in watch] == [
            NodeAccepted("node-a"),
            NodeFailed("not drained"),
        ]

    (request,) = peer.requests
    assert request.kind == "node.drain"
    assert request.mode == Envelope.MODE_RPC
    assert MsgPackSerializer.decode(request.payload) == {"wait": True}


@pytest.mark.parametrize("op", ["join", "drain"])
async def test_no_wait_yields_acceptance_and_releases_stream(
    peer: _Peer, op: str
) -> None:
    peer.replies.append((f"node.{op}.accept", {"node_id": "node-a"}))
    events = (
        peer.node.join(JoinRequest(("seed-a",)))
        if op == "join"
        else peer.node.drain(DrainRequest())
    )

    async with aclosing(events):
        assert await anext(events) == NodeAccepted("node-a")
        assert not peer.transport._client._streams
        assert [event async for event in events] == []

    (request,) = peer.requests
    assert MsgPackSerializer.decode(request.payload)["wait"] is False


@pytest.mark.parametrize("wait", [False, True])
async def test_rejection_is_an_error_and_never_a_success_event(
    peer: _Peer, wait: bool
) -> None:
    peer.replies.append(("node.drain.reject", {"message": "not ready"}))

    async with aclosing(peer.node.drain(DrainRequest(wait))) as events:
        with pytest.raises(RequestRejectedError, match="not ready"):
            await anext(events)

    assert len(peer.requests) == 1
    assert not peer.transport._client._streams


@pytest.mark.parametrize(
    ("accepted", "kind", "payload"),
    [
        (
            False,
            "node.join.progress",
            {"stage": "joining", "bytes_transferred": None},
        ),
        (False, "node.join.heartbeat", {}),
        (False, "node.join.completed", {"node_id": "node-a"}),
        (False, "node.join.failed", {"message": "error"}),
        (False, "node.drain.accept", {"node_id": "node-a"}),
        (False, "node.join.accept", b"\xc1"),
        (True, "node.join.accept", {"node_id": "node-a"}),
        (True, "node.join.reject", {"message": "already admitted"}),
        (True, "node.join.heartbeat", {"extra": 1}),
        (True, "node.join.progress", {"label": "phase", "value": "READY"}),
        (True, "node.join.completed", {}),
        (True, "node.join.completed", {"node_id": "another-node"}),
        (
            True,
            "node.join.progress",
            {"stage": "draining", "bytes_transferred": None},
        ),
        (
            True,
            "node.join.transfer",
            {
                "direction": "sent",
                "bytes_transferred": 1,
                "elapsed_seconds": 1,
                "idle_seconds": 0,
            },
        ),
    ],
)
async def test_watch_rejects_invalid_response_and_unregisters(
    peer: _Peer, accepted: bool, kind: str, payload: object
) -> None:
    if accepted:
        peer.replies.append(("node.join.accept", {"node_id": "node-a"}))

    peer.replies.append((kind, payload))

    async with aclosing(peer.node.join(JoinRequest(wait=True))) as watch:
        if accepted:
            assert await anext(watch) == NodeAccepted("node-a")

        with pytest.raises(ResponseError):
            await anext(watch)

        (request,) = peer.requests
        assert request.correlation_id.bytes not in peer.transport._client._streams


async def test_disconnect_after_accept_is_an_error_not_completion_or_replay(
    peer: _Peer,
) -> None:
    peer.replies.append(("node.drain.accept", {"node_id": "node-a"}))

    async with aclosing(peer.node.drain(DrainRequest(wait=True))) as watch:
        assert await anext(watch) == NodeAccepted("node-a")
        await peer.server.stop()

        with pytest.raises(ConnectionError):
            await anext(watch)

    assert len(peer.requests) == 1
    assert not peer.transport._client._streams


@pytest.mark.parametrize("cancel", [False, True], ids=["early-close", "cancel"])
async def test_abandoned_watch_unregisters_without_closing_shared_connection(
    peer: _Peer, cancel: bool
) -> None:
    peer.replies.append(("node.join.accept", {"node_id": "node-a"}))

    async with aclosing(peer.node.join(JoinRequest(wait=True))) as watch:
        assert await anext(watch) == NodeAccepted("node-a")

        if cancel:
            waiting = asyncio.Event()

            async def next_event() -> NodeOperationEvent:
                waiting.set()
                return await anext(watch)

            async with asyncio.TaskGroup() as group:
                pending = group.create_task(next_event())
                await waiting.wait()
                pending.cancel()

            assert pending.cancelled()

    assert len(peer.requests) == 1
    assert not peer.transport._client._streams
    assert peer.transport.is_connected


async def test_transport_stream_idle_timeout_unregisters_and_never_replays(
    peer: _Peer,
) -> None:
    peer.replies.append(("node.drain.accept", {"node_id": "node-a"}))

    async with aclosing(
        peer.transport.stream("node.drain", {"wait": True}, timeout=0.25)
    ) as replies:
        assert (await anext(replies)).kind == "node.drain.accept"

        with pytest.raises(ResponseTimeoutError):
            await anext(replies)

    assert len(peer.requests) == 1
    assert not peer.transport._client._streams
