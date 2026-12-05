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

from tourclient import KvService
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.main import main
from tourctl.bootstrap.terminal import terminal_result
from tourctl.core.interactive import UNKNOWN_RESULT, SessionNotice
from tourctl.core.kv import use_kv_service
from tourctl.core.render import render_json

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


def test_node_inspect_emphasizes_section_titles_but_not_node_data(
    terminal: TerminalStream,
) -> None:
    report = (
        "Inspecting example:7001 (node-3) ...\nSnapshot at: 2026-12-05\n\n"
        "  Cluster membership  (as seen by node-3)\n"
        "    Members:  1 total\n      node-3   READY"
    )

    with redirect_stdout(terminal):
        result = terminal_result(report)

    assert isinstance(result, Text)
    assert result.plain == f"\n{report}\n"
    console = Console()

    for label in ("Inspecting", "Snapshot at", "Cluster membership", "Members"):
        assert result.get_style_at_offset(console, result.plain.index(label)).bold

    for value in ("example:7001", "as seen by node-3", "1 total", "READY"):
        assert not result.get_style_at_offset(console, result.plain.index(value))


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
