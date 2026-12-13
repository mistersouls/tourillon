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

import re
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest.mock import AsyncMock

import pytest
from prompt_toolkit import print_formatted_text
from prompt_toolkit.application import create_app_session
from prompt_toolkit.data_structures import Size
from prompt_toolkit.output.vt100 import Vt100_Output
from rich.color import Color
from rich.console import Console
from rich.text import Text

from tests.helpers.status import make_node_status
from tourclient import KvService
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.main import main
from tourctl.bootstrap.terminal import progress_writer, terminal_result
from tourctl.core.ae import (
    render_bucket,
    render_buckets,
    render_page,
    render_partition,
    render_run,
    render_versions,
)
from tourctl.core.interactive import UNKNOWN_RESULT, SessionNotice
from tourctl.core.kv import use_kv_service
from tourctl.core.node_info import render_info
from tourctl.core.node_list import render_members
from tourctl.core.node_operation import OperationOutput
from tourctl.core.render import render_json
from tourctl.core.status import render_status
from tourlib.models.ae import (
    BucketDetail,
    BucketEntry,
    BucketListPage,
    BucketReplica,
    PartitionDetail,
    PartitionRoots,
    PartitionsPage,
    ReplicaRoot,
    RunReport,
    VersionEntry,
    VersionReplica,
    VersionsPage,
)
from tourlib.models.members import MemberEntry, NodeListPage
from tourlib.models.node import NodeInfo

pytestmark = pytest.mark.tourctl


class TerminalStream(StringIO):
    def isatty(self) -> bool:
        return True


@pytest.fixture
def terminal(monkeypatch: pytest.MonkeyPatch) -> TerminalStream:
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("TERM", "xterm")
    return TerminalStream()


def test_terminal_styles_prompt_notices_and_report_without_styling_values(
    terminal: TerminalStream,
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        output = ConsoleOutput()
        print_formatted_text(output.prompt("souls"))
        output.notice(SessionNotice("connected", "node-1"))
        output.result(
            "Found\n  Key              [bold]\n  Value            :smile:\n"
            "                   next line"
        )
        output.notice(SessionNotice("warning", UNKNOWN_RESULT))
        output.error("Invalid KV input: invalid value")
        output.result("Not found.")

    text = Text.from_ansi(terminal.getvalue().replace("\r\n", "\n"))
    console = Console()

    for word, color in [
        ("souls", "cyan"),
        ("node-1", "cyan"),
        ("Found", "green"),
        ("Result unknown", "yellow"),
        ("Invalid KV input", "red"),
    ]:
        style = text.get_style_at_offset(console, text.plain.index(word))
        assert style.bold and style.color is not None
        assert style.color.number == Color.parse(color).number

    for label in ("tourctl", "Key", "Value"):
        style = text.get_style_at_offset(console, text.plain.index(label))
        assert style.bold and style.color is None

    for value in ("[bold]", ":smile:", "next line", "invalid value", "Not found."):
        style = text.get_style_at_offset(console, text.plain.index(value))
        assert not style.bold and style.color is None


@pytest.mark.parametrize("reason", ["NO_COLOR", "dumb", "pipe"])
def test_plain_output_disables_color_and_bold(
    reason: str, terminal: TerminalStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    stream = terminal

    if reason == "NO_COLOR":
        monkeypatch.setenv("NO_COLOR", "1")
    elif reason == "dumb":
        monkeypatch.setenv("TERM", "dumb")
    else:
        stream = StringIO()

    with redirect_stdout(stream):
        output = ConsoleOutput()
        output.error("Invalid KV input: [bold]")

    assert output.prompt("souls") == "tourctl[souls]> "
    assert stream.getvalue() == "Invalid KV input: [bold]\n\n"


def test_json_is_literal_and_unpadded_even_on_a_color_terminal(
    terminal: TerminalStream,
) -> None:
    payload = '{\n  "key": "[bold]",\n  "value": ":smile:"\n}'

    with redirect_stdout(terminal):
        output = ConsoleOutput()
        output.needs_separator = True
        output.result(render_json({"key": "[bold]", "value": ":smile:"}))

    assert terminal.getvalue() == payload + "\n"


def _run_repair(stdout: StringIO, *options: str) -> str:
    kv = AsyncMock(spec=KvService)
    kv.repair.return_value = {
        "issue": "repaired",
        "replicas": 2,
        "token": "[bold]:smile:" + "x" * 120,
    }

    with (
        use_kv_service(kv),
        redirect_stdout(stdout),
        pytest.raises(SystemExit) as exit_info,
    ):
        main(["repair", "abc", *options])

    assert exit_info.value.code == 0
    return stdout.getvalue()


def test_one_shot_terminal_styles_the_same_report_without_reinterpreting_data(
    terminal: TerminalStream,
) -> None:
    compact = _run_repair(StringIO())
    styled = _run_repair(terminal)
    # Text.from_ansi discards the last newline, irrespective of its style.
    text = Text.from_ansi(styled + "END")

    assert text.plain == "\n" + compact + "\nEND"
    assert "[bold]:smile:" + "x" * 120 in compact
    assert "\x1b" not in compact and compact.startswith("Write repair\n")
    console = Console()
    heading = text.get_style_at_offset(console, text.plain.index("Write repair"))
    assert heading.bold and heading.color.number == Color.parse("green").number
    assert text.get_style_at_offset(console, text.plain.index("Token")).bold
    assert not text.get_style_at_offset(console, text.plain.index("[bold]"))


def test_one_shot_no_color_disables_bold_but_keeps_terminal_spacing(
    terminal: TerminalStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NO_COLOR", "1")
    assert _run_repair(terminal) == "\n" + _run_repair(StringIO()) + "\n"


@pytest.mark.parametrize("interactive", [False, True])
def test_stream_has_bold_labels_and_only_final_success_is_green(
    interactive: bool, terminal: TerminalStream
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")
    with redirect_stdout(terminal), create_app_session(output=vt):
        output = ConsoleOutput()
        output.needs_separator = True
        progress = output.progress if interactive else progress_writer.get()
        progress(OperationOutput("Join requested · [peer]:7001"))
        progress(OperationOutput("  Phase          READY"))
        if interactive:
            output.result("Join completed · [node]")
        else:
            Console(file=terminal).print(terminal_result("Join completed · [node]"))

    text = Text.from_ansi(terminal.getvalue().replace("\r\n", "\n") + "END")
    assert text.plain == (
        "\nJoin requested · [peer]:7001\n"
        "  Phase          READY\n\nJoin completed · [node]\n\nEND"
    )
    console = Console()
    for label in ("Join requested", "Phase"):
        style = text.get_style_at_offset(console, text.plain.index(label))
        assert style.bold and style.color is None
    completed = text.get_style_at_offset(console, text.plain.index("Join completed"))
    assert completed.bold and completed.color.number == Color.parse("green").number
    for literal in ("[peer]", "READY", "[node]"):
        assert not text.get_style_at_offset(console, text.plain.index(literal))


def test_node_status_emphasizes_titles_and_labels_but_not_node_data(
    terminal: TerminalStream,
) -> None:
    report = render_status(make_node_status())

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    assert result.plain == f"\n{report}\n"
    console = Console()

    for label in ("Node status", "Identity", "Ring", "Node ID", "Replica pids"):
        assert result.get_style_at_offset(console, result.plain.index(label)).bold

    for value in ("observed at", "node-2", "131,072", "0 – 24,575", "READY"):
        assert not result.get_style_at_offset(console, result.plain.index(value))


@pytest.mark.parametrize("interactive", [False, True])
def test_ae_run_emphasizes_title_and_labels_without_coloring_values(
    interactive: bool, terminal: TerminalStream
) -> None:
    report = render_run(
        "127.0.0.1:8001",
        RunReport(
            "node-2",
            "node-3",
            "127.0.0.1:9001",
            42,
            18,
            "completed",
            "different",
            "match",
            2,
            3,
            1200,
            2400,
            10,
            2.0,
            None,
        ),
    )
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        if interactive:
            ConsoleOutput().result(report)
        else:
            Console(file=terminal).print(terminal_result(report))

    text = Text.from_ansi(terminal.getvalue().replace("\r\n", "\n"))
    console = Console()

    for label in (
        "AE run",
        "Initiator",
        "Peer",
        "Result",
        "Before",
        "After",
        "Pulled",
        "Pushed",
        "Scanned",
        "Elapsed",
    ):
        style = text.get_style_at_offset(console, text.plain.index(label))
        assert style.bold and style.color is None

    for value in (
        "partition: 42",
        "bucket: 18",
        "node-2",
        "127.0.0.1:9001",
        "completed",
        "different",
        "match",
        "2 versions applied",
        "00:02",
    ):
        assert not text.get_style_at_offset(console, text.plain.index(value))


def test_node_info_emphasizes_title_and_labels_but_not_node_data(
    terminal: TerminalStream,
) -> None:
    report = render_info(NodeInfo("node-2", "127.0.0.1:8001", "READY", 2))

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    assert result.plain == f"\n{report}\n"
    console = Console()

    for label in ("Node info", "Node ID", "Address", "Phase", "Epoch"):
        style = result.get_style_at_offset(console, result.plain.index(label))
        assert style.bold and style.color is None

    for value in ("node-2", "127.0.0.1:8001", "READY", "2"):
        assert not result.get_style_at_offset(console, result.plain.index(value))


@pytest.mark.parametrize("detail", [False, True])
def test_ae_partition_report_emphasizes_its_title_not_its_cells(
    detail: bool, terminal: TerminalStream
) -> None:
    root = bytes(7) + b"\x01" + bytes(16)
    replicas = (ReplicaRoot("node-1", root), ReplicaRoot("node-2", root))
    page = PartitionsPage(
        "node-1", (PartitionRoots(42, replicas),), None, 1, False, 65536
    )
    if detail:
        report = render_partition(PartitionDetail("node-1", page.partitions[0]))
    else:
        report = render_page(page)

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    console = Console()
    title = "AE partition 42" if detail else "AE partitions"
    style = result.get_style_at_offset(console, result.plain.index(title))
    assert style.bold and style.color is None

    for value in ("node-1", "Replica" if detail else "Partition", "match"):
        assert not result.get_style_at_offset(console, result.plain.index(value))


@pytest.mark.parametrize("interactive", [False, True])
def test_ae_partition_summary_highlights_counts_but_not_cursor(
    interactive: bool, terminal: TerminalStream
) -> None:
    report = render_page(PartitionsPage("node-1", (), 41, 42, True, 65536))
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        if interactive:
            ConsoleOutput().result(report)
        else:
            Console(file=terminal).print(terminal_result(report))

    text = Text.from_ansi(terminal.getvalue().replace("\r\n", "\n"))
    console = Console()
    for value in ("0 partitions displayed", "42 scanned"):
        style = text.get_style_at_offset(console, text.plain.index(value))
        assert style.bold and style.color is not None
        assert style.color.number == Color.parse("green").number

    for value in ("next cursor: 41", "incomplete observations"):
        assert not text.get_style_at_offset(console, text.plain.index(value))


@pytest.mark.parametrize("detail", [False, True])
def test_ae_bucket_report_emphasizes_its_title_not_its_cells(
    detail: bool, terminal: TerminalStream
) -> None:
    cell = bytes(8) + b"\x01" + bytes(15)
    replica = BucketReplica("node-1", cell)
    if detail:
        report = render_bucket(BucketDetail("node-1", 42, 18, (replica,)))
    else:
        report = render_buckets(
            BucketListPage(
                "node-1",
                42,
                ("node-1",),
                (BucketEntry(18, (replica,)),),
                None,
                False,
            )
        )

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    console = Console()
    title = "AE bucket 18" if detail else "AE buckets"
    style = result.get_style_at_offset(console, result.plain.index(title))
    assert style.bold and style.color is None

    for value in ("node-1", "Replica", cell[8:].hex()):
        assert not result.get_style_at_offset(console, result.plain.index(value))


def test_ae_bucket_page_summary_highlights_count_but_not_cursor(
    terminal: TerminalStream,
) -> None:
    entry = BucketEntry(18, (BucketReplica("node-1", None, "timeout"),))
    page = BucketListPage("node-1", 42, ("node-1",), (entry,), 18, True)
    report = render_buckets(page)

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    console = Console()
    summary = result.get_style_at_offset(
        console, result.plain.index("1 buckets displayed")
    )
    assert summary.bold and summary.color is not None
    assert summary.color.number == Color.parse("green").number
    assert not result.get_style_at_offset(
        console, result.plain.index("next cursor: 18")
    )


def test_ae_versions_report_matches_bucket_title_and_summary_styles(
    terminal: TerminalStream,
) -> None:
    page = VersionsPage(
        "observer",
        42,
        18,
        ("node-1",),
        (
            VersionEntry(
                1000,
                0,
                "node-1",
                b"users",
                b"alice",
                (VersionReplica("node-1", True),),
            ),
        ),
        None,
        False,
    )
    report = render_versions(page)

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    assert re.search(r"^Version\s+Namespace", result.plain, re.MULTILINE)
    console = Console()
    title = result.get_style_at_offset(console, result.plain.index("AE versions"))
    summary = result.get_style_at_offset(
        console, result.plain.index("1 versions displayed")
    )
    assert title.bold and title.color is None
    assert summary.bold and summary.color.number == Color.parse("green").number


def test_member_list_highlights_only_title_and_count(terminal: TerminalStream) -> None:
    page = NodeListPage(
        "self", (MemberEntry("self", "self:9000", "READY", None, 2),), "self"
    )

    with redirect_stdout(terminal):
        result = terminal_result(render_members(page))

    assert isinstance(result, Text)
    console = Console()
    title = result.get_style_at_offset(console, result.plain.index("Members"))
    count = result.get_style_at_offset(
        console, result.plain.index("1 member displayed")
    )
    assert title.bold and title.color is None
    assert count.bold and count.color.number == Color.parse("green").number
    for value in ("observer: self", "READY", "next cursor: self"):
        assert not result.get_style_at_offset(console, result.plain.index(value))


@pytest.mark.parametrize("interactive", [False, True])
def test_live_only_progress_is_dropped_when_the_line_cannot_refresh(
    interactive: bool,
) -> None:
    stream = StringIO()

    with redirect_stdout(stream):
        output = ConsoleOutput()
        progress = output.progress if interactive else progress_writer.get()
        progress(OperationOutput("Partition scan · 1 / 2", live=True, live_only=True))

    assert stream.getvalue() == ""


@pytest.mark.parametrize("interactive", [False, True])
def test_partition_scan_progress_refreshes_one_bold_line(
    interactive: bool, terminal: TerminalStream
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        output = ConsoleOutput()
        output.needs_separator = True
        progress = output.progress if interactive else progress_writer.get()

        for scanned in ("4,096", "8,192"):
            progress(
                OperationOutput(
                    f"Partition scan · {scanned} / 8,192 scanned",
                    live=True,
                    live_only=True,
                )
            )

        if interactive:
            output.result("AE partitions · observer: node-1")

    raw = terminal.getvalue().replace("\r\n", "\n")
    rendered = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", raw)
    first = rendered.index("Partition scan · 4,096")
    second = rendered.index("Partition scan · 8,192")
    assert "\n" not in rendered[first:second]
    assert re.search(r"\x1b\[[0-9;]*1mPartition scan\x1b\[0m · 8,192", raw)
    assert not interactive or "8,192 scanned\n\nAE partitions" in rendered


def test_live_transfer_replaces_one_terminal_line_and_finishes_before_result(
    terminal: TerminalStream,
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        output = ConsoleOutput()
        output.progress(
            OperationOutput(
                "  Replica AE     sync-in · 1.0MiB received · elapsed 00:10", live=True
            )
        )
        output.progress(
            OperationOutput(
                "  Replica AE     sync-in · 2.0MiB received · elapsed 00:20", live=True
            )
        )
        output.result("Join completed · node-a")

    rendered = terminal.getvalue().replace("\r\n", "\n")
    assert rendered.count("\r") == 2
    assert "1.0MiB" in rendered and "2.0MiB" in rendered
    assert "Join completed" in rendered and "node-a\n\n" in rendered


def test_one_shot_transfer_progress_refreshes_before_final_report(
    terminal: TerminalStream,
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        progress = progress_writer.get()
        progress(
            OperationOutput(
                "  Replica AE     sync-out · 1.0MiB sent · elapsed 00:10", live=True
            )
        )
        progress(
            OperationOutput(
                "  Replica AE     sync-out · 2.0MiB sent · elapsed 00:20", live=True
            )
        )
        Console(file=terminal).print(terminal_result("Drain completed · node-b"))

    rendered = terminal.getvalue().replace("\r\n", "\n")
    assert rendered.count("\r") == 2
    assert "2.0MiB" in rendered
    assert "Drain completed" in rendered and "node-b" in rendered
    assert rendered.index("\n") < rendered.index("Drain completed")


@pytest.mark.parametrize("interactive", [False, True])
def test_refresh_is_explicit_not_inferred_from_message_text(
    interactive: bool, terminal: TerminalStream
) -> None:
    vt = Vt100_Output(terminal, lambda: Size(rows=24, columns=100), term="xterm")

    with redirect_stdout(terminal), create_app_session(output=vt):
        output = ConsoleOutput()
        progress = output.progress if interactive else progress_writer.get()
        progress(OperationOutput("  Replica AE     text · elapsed 00:01"))
        progress(OperationOutput("  Arbitrary      updating", live=True))

        if interactive:
            output.result("Done")
        else:
            terminal_result("Done")

    assert terminal.getvalue().replace("\r\n", "\n").count("\r") == 1


def test_one_shot_json_is_byte_identical_on_terminal_and_pipe(
    terminal: TerminalStream,
) -> None:
    token = "[bold]:smile:" + "x" * 120
    expected = (
        f'{{\n  "issue": "repaired",\n  "replicas": 2,\n  "token": "{token}"\n}}\n'
    )
    assert (
        _run_repair(terminal, "--json") == _run_repair(StringIO(), "--json") == expected
    )


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        (["put", "key", "no", "--value-type", "int"], "Invalid KV input"),
        (["get"], "key"),
    ],
)
def test_one_shot_errors_are_spaced_and_red_on_stderr_only(
    args: list[str],
    reason: str,
    terminal: TerminalStream,
) -> None:
    stdout = StringIO()

    with (
        redirect_stdout(stdout),
        redirect_stderr(terminal),
        pytest.raises(SystemExit) as exit_info,
    ):
        main(args)

    assert exit_info.value.code == 1
    assert stdout.getvalue() == ""
    text = Text.from_ansi(terminal.getvalue() + "END")
    assert text.plain.startswith("\n") and text.plain.endswith("\n\nEND")
    assert reason.casefold() in text.plain.casefold()
    style = text.get_style_at_offset(Console(), 1)
    assert style.bold and style.color.number == Color.parse("red").number
