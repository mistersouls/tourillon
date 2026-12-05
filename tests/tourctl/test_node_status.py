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

import json
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.helpers.status import make_failure, make_node_status
from tourclient import StatusService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourctl.core.status import render_status
from tourlib.models.status import RingStatus

pytestmark = pytest.mark.tourctl
ADDRESS = "127.0.0.1:8001"

_REPORT = """\
Node status · observed at 2026-11-29 15:48:04 UTC

Identity
  Node ID             node-2
  Address             127.0.0.1:8001
  Phase               READY
  Epoch               2

Ring
  Partitions          131,072
  Replicated          97,088 · 74.1%
  Vnode ranges        4
  Replica pids        3 intervals
    0 – 24,575              24,576 partitions
    40,000 – 61,439         21,440 partitions
    80,000 – 131,071        51,072 partitions

Membership · local view
  Members             2
  Gossip hot loop     running
  Gossip AE loop      running
  AE cycles           46
  AE divergences      1
  Last AE peer        node-1
  Last AE at          2026-11-29 15:47:38 UTC
  Bootstrap           1 successful · 0 failed
  Last hot failure    none recorded
  Last AE failure     none recorded
  Last stop failure   none recorded

Replica anti-entropy
  Delivery loop       running
  Sweep loop          running
  Replica view        available
  Admission           open
  Sweeps completed    42
  Sessions            318
  Divergences         7
  Pulled              125 versions · 2.4MiB
  Pushed              84 versions · 850.0KiB
  Obligations         12 queued · 2 in flight
  Backlog             pending scan
  Last failure        none recorded"""


@pytest.fixture
def status(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=StatusService)
    service.status = AsyncMock(return_value=make_node_status())

    @asynccontextmanager
    async def connect(name: str, **settings):
        assert name == "status"
        assert settings["endpoint"] == "peer" and settings["bind"] == ADDRESS
        yield service

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return service


def test_status_prints_the_documented_report(
    status: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "status", ADDRESS])

    assert exc.value.code == 0
    assert capsys.readouterr().out == f"{_REPORT}\n"
    status.status.assert_awaited_once_with()


def test_status_json_keeps_raw_numbers_and_every_interval(
    status: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "status", ADDRESS, "--json"])

    assert exc.value.code == 0
    document = json.loads(capsys.readouterr().out)
    assert document["ring"]["pid_ranges"] == [
        [0, 24_575],
        [40_000, 61_439],
        [80_000, 131_071],
    ]
    assert document["replica"]["pulled_bytes"] == 2_516_582
    assert document["ring"]["replicated_partitions"] == 97_088


def test_status_renders_stopped_loops_failures_and_singular_units() -> None:
    report = make_node_status(
        ring=RingStatus(
            total_partitions=16,
            replicated_partitions=1,
            vnode_ranges=1,
            pid_ranges=((7, 7),),
        ),
        gossip=replace(
            make_node_status().gossip,
            hot_running=False,
            last_ae_peer=None,
            last_ae_at=None,
            last_stop_failure=make_failure("stop timed out"),
        ),
        replica=replace(
            make_node_status().replica,
            sweep_running=False,
            view_available=False,
            admission_open=False,
            backlog_pending=False,
            last_failure=make_failure(),
        ),
    )

    text = render_status(report)

    for line in (
        "  Replicated          1 · 6.2%",
        "  Replica pids        1 interval",
        "    7 – 7                   1 partition",
        "  Gossip hot loop     stopped",
        "  Last AE peer        none",
        "  Last AE at          none",
        "  Last stop failure   stop timed out · 2026-11-29 15:40:00 UTC",
        "  Sweep loop          stopped",
        "  Replica view        unavailable",
        "  Admission           closed",
        "  Backlog             none",
        "  Last failure        peer unreachable · 2026-11-29 15:40:00 UTC",
    ):
        assert line in text.splitlines()


def test_status_without_replicated_partitions_lists_no_interval() -> None:
    report = make_node_status(
        ring=RingStatus(
            total_partitions=16, replicated_partitions=0, vnode_ranges=0, pid_ranges=()
        ),
        observed_at="2026-11-29T15:48:04",
    )

    lines = render_status(report).splitlines()

    assert lines[0] == "Node status · observed at 2026-11-29 15:48:04 UTC"
    index = lines.index("  Replica pids        0 intervals")
    assert lines[index + 1] == ""


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (
            RequestRejectedError("node.status", {"message": "not ready"}),
            "Node status failed:",
        ),
        (
            ConnectionRefusedError("refused"),
            "Tourillon node refused the status connection: refused",
        ),
    ],
)
def test_status_failures_exit_with_a_status_message(
    status: MagicMock, error: Exception, message: str
) -> None:
    status.status.side_effect = error

    with pytest.raises(SystemExit) as exc:
        main(["node", "status", ADDRESS])

    assert str(exc.value.code).startswith(message)


def test_status_requires_an_address(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "status"])

    assert exc.value.code != 0
