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
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

import tourillon.bootstrap.handlers.node as handlers
from tests.helpers import start_envelope_server
from tests.tourillon.test_runtime_misc_coverage import _build_manager, _Storage
from tourillon.core.ae.goal import Goal
from tourillon.core.manager import Manager
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.state import NodeState
from tourillon.core.services.membership import MembershipOperation
from tourlib.envelope import Envelope, build_envelope, read_envelope
from tourlib.models.node import NodeCompleted, NodeHeartbeat, NodeProgress, NodeStage

pytestmark = pytest.mark.tourillon

_JOIN = [
    "joining",
    "bootstrapped",
    "sync_in",
    "synced_in",
    "ready",
]
_DRAIN = [
    "draining",
    "sync_out",
    "synced_out",
    "idle",
]


async def _runtime(op: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Manager:
    manager = _build_manager(tmp_path, _Storage())
    lifecycle = manager._lifecycle
    monkeypatch.setattr(handlers, "get_manager", lambda: manager)
    monkeypatch.setattr(lifecycle._peer_pool, "start", AsyncMock())
    monkeypatch.setattr(lifecycle._gossiper, "start", AsyncMock())
    monkeypatch.setattr(lifecycle, "_start_client", AsyncMock())
    monkeypatch.setattr(lifecycle, "_sync_full", AsyncMock(return_value=True))

    for method in ("start", "sync"):
        monkeypatch.setattr(lifecycle.ae_reconciler, method, AsyncMock())

    if op == "drain":
        ready = NodeState(manager.node_id, phase=MemberPhase.READY, tokens=("0x1",))
        await lifecycle._persistence.write(lifecycle._state_file, ready.to_document())
        peer = Member("node-b", "peer:9000", 1, MemberPhase.READY, ("0x2",))
        await manager._topologymgr.apply_member(peer)

    return manager


def _request(manager: Manager, op: str, **options: object) -> Envelope:
    data = {"seeds": ["seed:9000"], "wait": False} if op == "join" else {"wait": False}

    return build_envelope(
        kind=f"node.{op}",
        payload=manager.serializer.encode(data | options),
        schema_id=manager.serializer.schema_id,
    )


def _stream(request: Envelope) -> AsyncIterator[Envelope]:
    handler = handlers.dispatcher.lookup(request.kind)
    assert handler is not None
    return handler(request)


async def _collect(manager: Manager, request: Envelope) -> list[tuple[str, dict]]:
    async with asyncio.timeout(2):
        frames = [frame async for frame in _stream(request)]

    assert all(frame.correlation_id == request.correlation_id for frame in frames)
    assert all(frame.kind.startswith(request.kind + ".") for frame in frames)

    return [
        (frame.kind.rsplit(".", 1)[1], manager.serializer.decode(frame.payload))
        for frame in frames
    ]


@pytest.mark.parametrize(
    ("op", "stage", "progress", "phase", "failure"),
    [
        ("join", None, _JOIN, "ready", None),
        ("drain", None, _DRAIN, "idle", None),
        ("join", "bootstrap", [*_JOIN[:1], "failed"], "failed", "bootstrap"),
        ("join", "sync", [*_JOIN[:3], "failed"], "failed", "AE error"),
        ("drain", "sync", _DRAIN[:2], "draining", "DRAINING"),
        ("join", "listen", _JOIN[:-1], "ready", "bind failed"),
        ("drain", "stop", _DRAIN, "idle", "AE error"),
    ],
)
async def test_wait_tracks_actual_operation_outcome(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    op: str,
    stage: str | None,
    progress: list[str],
    phase: str,
    failure: str | None,
) -> None:
    manager = await _runtime(op, tmp_path, monkeypatch)
    lifecycle = manager._lifecycle

    if stage == "bootstrap":
        monkeypatch.setattr(lifecycle, "_sync_full", AsyncMock(return_value=False))
    elif stage == "listen":
        monkeypatch.setattr(
            lifecycle, "_start_client", AsyncMock(side_effect=OSError("bind failed"))
        )
    elif stage is not None:
        monkeypatch.setattr(
            lifecycle.ae_reconciler,
            stage,
            AsyncMock(side_effect=RuntimeError("AE error")),
        )

    frames = await _collect(manager, _request(manager, op, wait=True))

    assert frames[0] == ("accept", {"node_id": manager.node_id})
    expected_progress = [
        (
            "progress",
            {
                "stage": item,
                "bytes_transferred": 0 if item in ("synced_in", "synced_out") else None,
            },
        )
        for item in progress
    ]
    assert frames[1:-1] == expected_progress
    assert (await lifecycle._load_state()).phase.value == phase

    if failure is None:
        assert frames[-1] == ("completed", {"node_id": manager.node_id})
    else:
        kind, payload = frames[-1]
        assert kind == "failed" and payload.keys() == {"message"}
        assert failure in payload["message"]


@pytest.mark.parametrize("op", ["join", "drain"])
async def test_invalid_wait_and_fnf_do_not_start_membership_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    manager = await _runtime(op, tmp_path, monkeypatch)
    state = await manager._lifecycle._load_state()
    rejected = await _collect(manager, _request(manager, op, wait="true"))
    assert len(rejected) == 1 and rejected[0][0] == "reject"

    for wait in (False, True):
        rpc = _request(manager, op, wait=wait)
        fnf = build_envelope(
            rpc.kind, rpc.payload, rpc.schema_id, mode=Envelope.MODE_FNF
        )
        assert await _collect(manager, fnf) == []

    assert await manager._lifecycle._load_state() == state


@pytest.mark.parametrize("op", ["join", "drain"])
async def test_no_wait_returns_while_ae_remains_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    manager = await _runtime(op, tmp_path, monkeypatch)
    blocked = asyncio.Event()

    async def wait_transfer(_goal: Goal) -> None:
        await blocked.wait()

    monkeypatch.setattr(manager._lifecycle.ae_reconciler, "sync", wait_transfer)

    try:
        frames = await _collect(manager, _request(manager, op, wait=False))
        assert frames == [("accept", {"node_id": manager.node_id})]
        assert manager._lifecycle.is_joining() or manager._lifecycle.is_draining()
    finally:
        await manager.stop()

    frames = await _collect(manager, _request(manager, op, wait=True))
    assert frames == [("reject", {"message": f"Cannot {op}: node is shutting down."})]


async def test_idle_heartbeat_then_shutdown_fails_pending_operation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await _runtime("drain", tmp_path, monkeypatch)
    blocked = asyncio.Event()
    lifecycle = manager._lifecycle

    async def sync(_goal: Goal) -> None:
        await blocked.wait()

    monkeypatch.setattr(lifecycle.ae_reconciler, "sync", sync)
    monkeypatch.setattr(handlers, "_HEARTBEAT_SECONDS", 0.01)
    request = _request(manager, "drain", wait=True)
    stream = _stream(request)

    async with asyncio.timeout(2):
        first = [await anext(stream) for _ in range(4)]
        assert [f.kind for f in first] == [
            "node.drain.accept",
            "node.drain.progress",
            "node.drain.progress",
            "node.drain.transfer",
        ]
        assert first[-1].correlation_id == request.correlation_id
        assert manager.serializer.decode(first[-1].payload)["bytes_transferred"] == 0
        assert lifecycle.is_draining()

        await manager.stop()
        last = [frame async for frame in stream]

    assert [f.kind for f in last] == ["node.drain.failed"]
    assert "shutdown" in manager.serializer.decode(last[0].payload)["message"]


async def test_transfer_progress_reports_operation_scoped_counts_and_direction() -> (
    None
):
    now = [10.0]
    operation = MembershipOperation("node-a", clock=lambda: now[0])
    events = operation.events(1)

    assert operation.goal is None
    assert operation.transfer_progress() is None

    operation.report(NodeStage.SYNC_IN)
    assert await anext(events) == NodeProgress(NodeStage.SYNC_IN)
    assert operation.goal is not None and operation.goal.kind == "sync_in"
    operation.goal.record(2048)
    now[0] = 15.0
    progress = operation.transfer_progress()

    assert progress is not None
    assert (progress.direction, progress.bytes_transferred) == ("received", 2048)
    assert (progress.elapsed_seconds, progress.idle_seconds) == (5.0, 5.0)

    now[0] = 76.0
    progress = operation.transfer_progress()
    assert progress is not None and progress.idle_seconds == 66.0

    operation.report(NodeStage.SYNCED_IN)
    assert await anext(events) == NodeProgress(NodeStage.SYNCED_IN, 2048)
    assert operation.goal is None
    assert operation.transfer_progress() is None

    operation.report(NodeStage.SYNC_OUT)
    assert await anext(events) == NodeProgress(NodeStage.SYNC_OUT)
    assert operation.goal is not None and operation.goal.kind == "sync_out"
    progress = operation.transfer_progress()
    assert progress is not None
    assert (progress.direction, progress.bytes_transferred) == ("sent", 0)

    operation.report(NodeStage.SYNCED_OUT)
    assert await anext(events) == NodeProgress(NodeStage.SYNCED_OUT, 0)
    await events.aclose()


def test_failed_stage_stops_transfer_observation() -> None:
    operation = MembershipOperation("node-a")
    operation.report(NodeStage.SYNC_IN)
    operation.report(NodeStage.FAILED)
    assert operation.goal is None
    assert operation.transfer_progress() is None


@pytest.mark.parametrize("size", [-1, True, 1.5])
def test_goal_rejects_invalid_sizes_without_mutating_progress(size: int) -> None:
    goal = Goal("sync_in", clock=lambda: 10.0)

    with pytest.raises(ValueError, match="transfer size"):
        goal.record(size)

    assert goal.snapshot().bytes_transferred == 0


def test_goal_is_per_operation_and_zero_bytes_do_not_reset_idle() -> None:
    now = [10.0]
    first = Goal("sync_in", clock=lambda: now[0])
    second = Goal("sync_in", clock=lambda: now[0])
    first.record(4096)
    now[0] = 25.0
    first.record(0)

    assert first.snapshot().bytes_transferred == 4096
    assert first.snapshot().idle_seconds == 15.0
    assert second.snapshot().bytes_transferred == 0
    second.record(128)
    assert second.snapshot().idle_seconds == 0.0
    assert first.snapshot().bytes_transferred == 4096


async def test_idle_operation_heartbeats_until_its_task_completes() -> None:
    operation = MembershipOperation("node-a")
    release = asyncio.Event()

    async def work() -> NodeCompleted:
        await release.wait()
        return NodeCompleted("node-a")

    task = operation.start(work(), name="test-join")
    stream = operation.events(0.001)

    try:
        async with asyncio.timeout(2):
            assert await anext(stream) == NodeHeartbeat()
            release.set()
            assert [event async for event in stream] == [NodeCompleted("node-a")]
            assert await task == NodeCompleted("node-a")
    finally:
        release.set()
        await task
        await stream.aclose()


async def test_wait_stream_reports_transfer_counters_during_anti_entropy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await _runtime("drain", tmp_path, monkeypatch)
    lifecycle = manager._lifecycle
    blocked = asyncio.Event()

    async def sync(goal: Goal) -> None:
        goal.record(4096)
        await blocked.wait()

    monkeypatch.setattr(lifecycle.ae_reconciler, "sync", sync)
    monkeypatch.setattr(handlers, "_HEARTBEAT_SECONDS", 0.01)
    request = _request(manager, "drain", wait=True)
    stream = _stream(request)

    try:
        async with asyncio.timeout(2):
            frames = [await anext(stream) for _ in range(4)]

        assert [frame.kind.rsplit(".", 1)[-1] for frame in frames] == [
            "accept",
            "progress",
            "progress",
            "transfer",
        ]
        assert manager.serializer.decode(frames[-1].payload) == {
            "direction": "sent",
            "bytes_transferred": 4096,
            "elapsed_seconds": pytest.approx(0.01, abs=0.1),
            "idle_seconds": pytest.approx(0.01, abs=0.1),
        }
    finally:
        blocked.set()
        await manager.stop()


async def test_tls_disconnect_releases_waiter_but_join_reaches_ready(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mtls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> None:
    manager = await _runtime("join", tmp_path, monkeypatch)
    handoff = asyncio.Event()
    detached = asyncio.Event()

    async def sync(_goal: Goal) -> None:
        await handoff.wait()

    monkeypatch.setattr(manager._lifecycle.ae_reconciler, "sync", sync)

    async def observed(request: Envelope) -> AsyncIterator[Envelope]:
        try:
            async for frame in handlers.join(request):
                yield frame
        finally:
            detached.set()

    server_ssl, client_ssl = mtls_contexts
    server = await start_envelope_server(
        {"node.join": observed}, server_ssl, max_in_flight=1
    )
    reader, writer = await asyncio.open_connection(
        *server.endpoint, ssl=client_ssl, server_hostname="localhost"
    )
    request = _request(manager, "join", wait=True)

    try:
        async with asyncio.timeout(3):
            # The second frame blocks the session's reader on its only slot.
            writer.write(request.to_bytes() + _request(manager, "join").to_bytes())
            await writer.drain()
            frames = [await read_envelope(reader) for _ in range(4)]
            assert frames[0].kind == "node.join.accept"
            assert manager.serializer.decode(frames[-1].payload)["stage"] == "sync_in"

            writer.close()
            await writer.wait_closed()
            await detached.wait()
            assert manager._lifecycle.is_joining()

            handoff.set()
            task = manager._lifecycle._join_task
            assert task is not None
            await task
            assert (await manager._lifecycle._load_state()).phase is MemberPhase.READY
    finally:
        handoff.set()
        writer.close()
        await server.stop()
        await manager.stop()
