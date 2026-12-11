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
import signal
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.helpers.status import make_node_status
from tourclient import ProbeService, StatusService, TourClient
from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.interactive import _dispatch_line
from tourctl.bootstrap.main import app, main
from tourctl.core.interactive import InteractiveClientSession
from tourctl.core.node_operation import _render
from tourctl.core.peer import peer_session
from tourlib.exceptions import ResponseTimeoutError, UnknownContextError
from tourlib.models.members import MemberEntry, NodeListPage, NodeListRequest
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeCompleted,
    NodeFailed,
    NodeOperationEvent,
    NodeProgress,
    NodeStage,
    NodeTransfer,
)

pytestmark = pytest.mark.tourctl
ADDRESS = "node-2:7001"


async def _accepted(*_) -> AsyncGenerator[NodeOperationEvent]:
    yield NodeAccepted("node-a")


@pytest.fixture
def node(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=NodeService)

    @asynccontextmanager
    async def connect(name: str, **settings):
        assert name == "node"
        assert settings["endpoint"] == "peer" and settings["bind"] == ADDRESS
        yield service

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return service


@pytest.mark.parametrize("action", ["join", "drain"])
def test_acceptance_is_pending_and_points_to_a_working_status_command(
    action: str, node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    node.join.side_effect = node.drain.side_effect = _accepted
    args = ["--seeds", "b:7001", "a:7001"] if action == "join" else []

    with pytest.raises(SystemExit) as exc:
        main(["node", action, ADDRESS, *args])

    assert exc.value.code == 0
    assert capsys.readouterr().out == (
        f"{action.capitalize()} requested\n"
        f"  Node address     {ADDRESS}\n"
        "  Completion       pending\n\n"
        f"Follow progress with tourctl node status {ADDRESS}\n"
    )
    command, args, _ = app.parse_args(["node", "status", ADDRESS])
    assert (
        command.__name__ == "node_status_command"
        and args.arguments["address"] == ADDRESS
    )
    if action == "join":
        node.join.assert_called_once_with(JoinRequest(("a:7001", "b:7001")))
    else:
        node.drain.assert_called_once_with(DrainRequest())


def test_list_renders_local_probe_and_continuation(
    node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    node.list_members.return_value = NodeListPage(
        "b", (MemberEntry("b", ADDRESS, "READY", None, 2),), "b"
    )

    with pytest.raises(SystemExit) as exc:
        main(["node", "list", ADDRESS, "--limit", "1", "--cursor", "a"])

    assert exc.value.code == 0
    title, _, header, row, _, summary = capsys.readouterr().out.splitlines()
    assert title == "Members · observer: b"
    assert header.split() == ["Node", "Address", "Phase", "Probe", "Epoch"]
    assert row.split() == ["b", ADDRESS, "READY", "—", "2"]
    assert summary == "1 member displayed · next cursor: b"
    node.list_members.assert_awaited_once_with(NodeListRequest(1, "a"))


@pytest.mark.parametrize(
    ("error", "hint"),
    [
        (
            RequestRejectedError("node.list", {"message": "offline"}),
            "Node list rejected: offline",
        ),
        (ConnectionRefusedError(), "refused the node list connection"),
    ],
)
def test_list_reports_observer_errors(
    node: MagicMock, error: Exception, hint: str
) -> None:
    node.list_members.side_effect = error

    with pytest.raises(SystemExit, match=hint):
        main(["node", "list", ADDRESS])


def test_list_requires_address_before_connecting(
    node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "list", "--json"])

    assert exc.value.code != 0
    assert "address" in capsys.readouterr().err.lower()
    node.list_members.assert_not_awaited()


def test_list_rejects_an_invalid_limit_before_connecting() -> None:
    with pytest.raises(SystemExit, match="Invalid node list options: limit"):
        main(["node", "list", ADDRESS, "--limit", "0"])


@pytest.mark.parametrize("action", ["join", "drain"])
def test_wait_outputs_observations_before_receiving_the_next_event(
    action: str, node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    title = action.capitalize()
    phase = "JOINING" if action == "join" else "DRAINING"

    async def events(*_) -> AsyncGenerator[NodeOperationEvent]:
        yield NodeAccepted("[node]:1")
        assert capsys.readouterr().out == f"{title} requested · {ADDRESS}\n"
        yield NodeProgress(NodeStage(phase.lower()))
        assert capsys.readouterr().out == f"  Phase          {phase}\n"
        stage = NodeStage.SYNCED_IN if action == "join" else NodeStage.SYNCED_OUT
        yield NodeProgress(stage, 1440)
        label = "sync-in" if action == "join" else "sync-out"
        direction = "received" if action == "join" else "sent"
        assert capsys.readouterr().out == (
            f"  Replica AE     {label} completed · 1.4KiB {direction}\n"
        )
        yield NodeCompleted("[node]:1")

    watch = getattr(node, action)
    watch.side_effect = events
    with pytest.raises(SystemExit) as exc:
        main(["node", action, ADDRESS, "--wait"])

    assert exc.value.code == 0
    assert capsys.readouterr().out == f"{title} completed · [node]:1\n"
    watch.assert_called_once()


@pytest.mark.parametrize("event", ["rejected", "failed", "lost", "incomplete"])
def test_authoritative_refusal_or_failure_is_distinct_from_lost_tracking(
    event: str, node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    async def events(*_) -> AsyncGenerator[NodeOperationEvent]:
        if event != "rejected":
            yield NodeAccepted("node-a")
        if event == "lost":
            raise ResponseTimeoutError("lost contact")
        if event == "rejected":
            raise RequestRejectedError("node.drain", {"message": "reason from node"})
        if event == "failed":
            yield NodeFailed("reason from node")

    node.drain.side_effect = events
    with pytest.raises(SystemExit) as exc:
        main(["node", "drain", ADDRESS, "--wait"])

    message = str(exc.value)
    if event in {"rejected", "failed"}:
        assert message == f"Drain {event}: reason from node"
    else:
        assert message.startswith("Result unknown:") and "may continue" in message
        assert f"tourctl node status {ADDRESS}" in message

    assert "completed" not in capsys.readouterr().out
    node.drain.assert_called_once_with(DrainRequest(wait=True))


@pytest.mark.parametrize(
    ("direction", "expected"),
    [
        (
            "received",
            "sync-in · 1.0MiB received · elapsed 01:05 · "
            "no new data received for 01:01",
        ),
        (
            "sent",
            "sync-out · 1.0MiB sent · elapsed 01:05 · no new data sent for 01:01",
        ),
    ],
)
def test_transfer_updates_explain_bytes_elapsed_and_idle_time(
    direction: str, expected: str
) -> None:
    output = _render(
        NodeTransfer(
            direction=direction,
            bytes_transferred=1024 * 1024,
            elapsed_seconds=65,
            idle_seconds=61,
        ),
        "Join",
        ADDRESS,
        True,
    )
    assert output.text == f"  Replica AE     {expected}"
    assert output.live and not output.final


@pytest.mark.parametrize(
    ("stage", "expected"),
    [
        (NodeStage.SYNCED_IN, "sync-in completed · 0B received"),
        (NodeStage.SYNCED_OUT, "sync-out completed · 1.4KiB sent"),
    ],
)
def test_sync_completion_reports_total_bytes(stage: NodeStage, expected: str) -> None:
    bytes_transferred = 0 if stage is NodeStage.SYNCED_IN else 1440
    output = _render(NodeProgress(stage, bytes_transferred), "Join", ADDRESS, True)

    assert output.text == f"  Replica AE     {expected}"
    assert not output.live and not output.final


@pytest.mark.parametrize("action", ["join", "drain"])
def test_unary_rejection_or_lost_acknowledgement_never_completes_or_replays(
    action: str, node: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    call = getattr(node, action)
    call.side_effect = RequestRejectedError(
        f"node.{action}", {"message": "already running"}
    )
    with pytest.raises(SystemExit, match="rejected: already running"):
        main(["node", action, ADDRESS])

    async def lost_ack(*_) -> AsyncGenerator[NodeOperationEvent]:
        raise ConnectionError("transport closed")
        yield  # Establish an async generator whose first read fails.

    call.reset_mock()
    call.side_effect = lost_ack
    with pytest.raises(SystemExit, match="Result unknown:"):
        main(["node", action, ADDRESS])

    call.assert_called_once()
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("error", "hint"),
    [
        (ConnectionRefusedError(), "refused the join connection"),
        (UnknownContextError("prod"), "Unknown client context 'prod'"),
    ],
)
def test_cannot_connect_before_sending_is_not_an_unknown_outcome(
    monkeypatch: pytest.MonkeyPatch, error: Exception, hint: str
) -> None:
    @asynccontextmanager
    async def unavailable(*_, **settings):
        assert settings["context_name"] == "prod"
        raise error
        yield

    monkeypatch.setattr("tourctl.core.peer.client", unavailable)
    with pytest.raises(SystemExit) as exc:
        main(["node", "join", ADDRESS, "--context=prod"])
    assert str(exc.value).startswith("Command not sent:") and hint in str(exc.value)


def _shell() -> InteractiveClientSession:
    client = MagicMock(spec=TourClient)
    client.is_connected = False
    client.probe = MagicMock(spec=ProbeService)
    client.probe.ping = AsyncMock(
        side_effect=AssertionError("peer command contacted the KV endpoint")
    )
    return InteractiveClientSession(client, ConsoleOutput().notice)


async def test_peer_session_reuses_switches_and_closes_explicit_targets(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    actions = []
    shell, output = _shell(), ConsoleOutput()
    peer = MagicMock(spec=TourClient)
    peer.is_connected = True
    peer.node = MagicMock(spec=NodeService)
    peer.node.drain.side_effect = _accepted
    peer.node.list_members.return_value = NodeListPage("first", (), None)
    peer.status = MagicMock(spec=StatusService)
    peer.status.status = AsyncMock(return_value=make_node_status())

    @asynccontextmanager
    async def connect(*, bind, endpoint, tourconf, context_name):
        assert (endpoint, tourconf, context_name) == ("peer", "custom.toml", "prod")
        actions.append(("open", bind))
        try:
            yield peer
        finally:
            actions.append(("close", bind))

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    async with peer_session("custom.toml", "prod"):
        assert await _dispatch_line(app, shell, "/node drain first:7001", output)
        assert "Follow progress with /node status first:7001" in capsys.readouterr().out
        assert await _dispatch_line(app, shell, "/node status first:7001", output)
        assert "Node status · observed at" in capsys.readouterr().out
        assert await _dispatch_line(app, shell, "/node drain second:7001", output)
        assert actions == [
            ("open", "first:7001"),
            ("close", "first:7001"),
            ("open", "second:7001"),
        ]
        assert await _dispatch_line(app, shell, "/node list first:7001", output)
        assert "No members on this page." in capsys.readouterr().out
        assert await _dispatch_line(app, shell, "/node list first:7001 --json", output)
        assert actions[-2:] == [("close", "second:7001"), ("open", "first:7001")]

    assert actions[-1] == ("close", "first:7001")
    assert peer.node.list_members.await_count == 2
    assert peer.node.drain.call_count == 2
    peer.status.status.assert_awaited_once()


async def test_ctrl_c_stops_watching_closes_peer_and_keeps_the_prompt_usable(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    shell, output = _shell(), ConsoleOutput()
    peer = MagicMock(spec=TourClient)
    peer.node = MagicMock(spec=NodeService)
    peer.is_connected = True
    closed = []

    @asynccontextmanager
    async def connect(**_):
        try:
            yield peer
        finally:
            closed.append("connection")

    async def events(*_) -> AsyncGenerator[NodeOperationEvent]:
        try:
            yield NodeAccepted("node-a")
            signal.raise_signal(signal.SIGINT)
            await asyncio.Event().wait()
        finally:
            closed.append("stream")

    peer.node.drain.side_effect = events
    monkeypatch.setattr("tourctl.core.peer.client", connect)

    async with peer_session(None, "prod"):
        for _ in range(2):
            assert await asyncio.wait_for(
                _dispatch_line(app, shell, f"/node drain {ADDRESS} --wait", output), 5
            )
            text = capsys.readouterr().out
            assert f"Drain requested · {ADDRESS}" in text
            assert "Result unknown:" in text and "completed" not in text
            assert f"/node status {ADDRESS}" in text
            assert await _dispatch_line(app, shell, "/help node drain", output)
            assert "--wait" in capsys.readouterr().out

    assert closed == ["stream", "connection"] * 2
    assert peer.node.drain.call_count == 2
