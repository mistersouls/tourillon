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
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourctl.bootstrap.terminal import progress_writer
from tourctl.core.membership import _sync_with_progress
from tourctl.core.node_operation import OperationOutput
from tourlib.models.members import SyncReport, SyncRequest
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

pytestmark = pytest.mark.tourctl

_TOKENS = ("0x0000000000000000800000000000000a", "0xffffffffffffffffffffffffffffffff")


@pytest.fixture
def membership(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=MembershipService)
    service.vnodes.return_value = VNodesPage(
        "observer",
        (
            VNodeEntry(_TOKENS[0], "node-a", 7, 0, 2),
            VNodeEntry(_TOKENS[1], "node-b", None, None, 0),
        ),
        4,
    )

    @asynccontextmanager
    async def connect(name: str, *, endpoint: str, bind: str, **_):
        assert (name, endpoint, bind) == ("membership", "peer", "node:7001")
        yield service

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return service


@pytest.mark.parametrize("as_json", [False, True])
def test_vnodes_show_all_32_hex_digits(
    membership: MagicMock, as_json: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    args = [
        "membership",
        "vnodes",
        "node:7001",
        "--limit",
        "2",
        "--cursor",
        "2",
    ]
    with pytest.raises(SystemExit) as exc:
        main([*args, "--json"] if as_json else args)

    assert exc.value.code == 0
    output = capsys.readouterr().out
    membership.vnodes.assert_awaited_once_with(VNodesRequest(2, 2))
    if as_json:
        assert [row["token"] for row in json.loads(output)["vnodes"]] == list(_TOKENS)
    else:
        assert [
            row.split()[0] for row in output.splitlines() if row.startswith("0x")
        ] == list(_TOKENS)
        assert "7–0 (wrap)" in output and "—" in output
        assert "2 tokens displayed · next cursor: 4" in output


@pytest.mark.parametrize(
    ("exc", "message"),
    [
        (ConnectionRefusedError(), "refused the vnode listing connection"),
        (
            RequestRejectedError("membership.vnodes", {"message": "offline"}),
            "rejected: offline",
        ),
    ],
)
def test_vnodes_report_peer_errors(
    membership: MagicMock, exc: Exception, message: str
) -> None:
    membership.vnodes.side_effect = exc
    with pytest.raises(SystemExit, match=message):
        main(["membership", "vnodes", "node:7001"])


def test_vnodes_require_address_before_connecting(
    membership: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["membership", "vnodes", "--json"])

    assert exc.value.code != 0
    assert "address" in capsys.readouterr().err.lower()
    membership.vnodes.assert_not_awaited()


def test_vnodes_reject_invalid_limit_before_connecting() -> None:
    with pytest.raises(SystemExit, match="Invalid vnode list options: limit"):
        main(["membership", "vnodes", "node:7001", "--limit", "0"])


@pytest.mark.parametrize("as_json", [False, True])
def test_sync_contacts_first_address_and_submits_only_second(
    membership: MagicMock, as_json: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    report = SyncReport("a", "b", "other:8001", "completed", 2, 1, "matching", None)
    membership.sync.return_value = report
    args = ["membership", "sync", "node:7001", "other:8001"]
    with pytest.raises(SystemExit) as exc:
        main([*args, "--json"] if as_json else args)

    assert exc.value.code == 0
    membership.sync.assert_awaited_once_with(SyncRequest("other:8001"))
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output) == {**report.to_dict(), "addresses": args[2:]}
    else:
        assert "local: a (node:7001) · peer: b (other:8001)" in output
        assert "2 confirmed" in output and "matching at end of exchange" in output


@pytest.mark.parametrize(
    "addresses",
    [
        [],
        ["one:7001"],
        ["node-1", "two:8001"],
        ["one:7001", "node-2"],
        ["one:7001", "one:7001"],
    ],
)
def test_sync_requires_two_explicit_peer_addresses_before_connecting(
    monkeypatch: pytest.MonkeyPatch, addresses: list[str]
) -> None:
    connect = MagicMock()
    monkeypatch.setattr("tourctl.core.peer.client", connect)
    with pytest.raises(SystemExit) as exc:
        main(["membership", "sync", *addresses])
    assert exc.value.code != 0
    connect.assert_not_called()


def test_interrupted_coordinator_response_does_not_claim_zero_updates(
    membership: MagicMock,
) -> None:
    membership.sync.side_effect = TimeoutError()
    with pytest.raises(SystemExit) as exc:
        main(["membership", "sync", "node:7001", "other:8001", "--json"])

    report = json.loads(str(exc.value))
    assert report["exchange"] == "incomplete" and "outcome unknown" in report["error"]
    assert "local_updates" not in report and "peer_updates" not in report


async def test_sync_reports_progress_while_waiting_for_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = SyncReport("a", "b", "other:8001", "completed", 0, 0, "matching", None)
    service = MagicMock(spec=MembershipService)
    completed = asyncio.Event()
    progress_seen = asyncio.Event()
    updates: list[OperationOutput] = []

    async def wait_for_sync(_: SyncRequest) -> SyncReport:
        await completed.wait()
        return report

    def record(update: OperationOutput) -> None:
        updates.append(update)

        if update.live:
            progress_seen.set()

    service.sync = AsyncMock(side_effect=wait_for_sync)
    monkeypatch.setattr("tourctl.core.membership._SYNC_PROGRESS_INTERVAL", 0.001)
    token = progress_writer.set(record)

    try:
        task = asyncio.create_task(
            _sync_with_progress(
                service,
                SyncRequest("other:8001"),
                "node:7001",
                "other:8001",
                as_json=False,
            )
        )
        await asyncio.wait_for(progress_seen.wait(), timeout=1)
        completed.set()
        assert await task == report
    finally:
        progress_writer.reset(token)

    assert updates[0].text.endswith("connecting")
    assert updates[1].live and "elapsed" in updates[1].text


async def test_sync_json_mode_does_not_emit_progress() -> None:
    report = SyncReport("a", "b", "other:8001", "completed", 0, 0, "matching", None)
    service = MagicMock(spec=MembershipService)
    service.sync = AsyncMock(return_value=report)
    updates: list[OperationOutput] = []
    token = progress_writer.set(updates.append)

    try:
        assert (
            await _sync_with_progress(
                service,
                SyncRequest("other:8001"),
                "node:7001",
                "other:8001",
                as_json=True,
            )
            == report
        )
    finally:
        progress_writer.reset(token)

    assert updates == []


async def test_sync_cancellation_cancels_the_pending_rpc() -> None:
    service = MagicMock(spec=MembershipService)
    started = asyncio.Event()
    cancelled = asyncio.Event()
    updates: list[OperationOutput] = []

    async def wait_forever(_: SyncRequest) -> SyncReport:
        started.set()

        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    service.sync = AsyncMock(side_effect=wait_forever)
    token = progress_writer.set(updates.append)

    try:
        task = asyncio.create_task(
            _sync_with_progress(
                service,
                SyncRequest("other:8001"),
                "node:7001",
                "other:8001",
                as_json=False,
            )
        )
        await started.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        progress_writer.reset(token)

    assert cancelled.is_set()
