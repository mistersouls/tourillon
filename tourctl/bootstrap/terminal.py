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

import os
import re
import sys
from collections.abc import Callable, Iterable, Iterator
from contextvars import ContextVar
from functools import partial
from typing import TextIO

from cyclopts.exceptions import CycloptsError
from rich.console import Console
from rich.text import Text

from tourctl.core.kv import LABEL_WIDTH
from tourctl.core.node_operation import PROGRESS_LABEL_WIDTH, OperationOutput
from tourctl.core.render import JsonDocument
from tourctl.core.status import STATUS_LABEL_WIDTH

_PAGE_SUMMARY = re.compile(
    r"\d+ (?:partitions displayed · [\d,]+ scanned|(?:buckets|versions|members?|tokens?|differences?) displayed)"
)


def supports_style(stream: TextIO) -> bool:
    return (
        stream.isatty()
        and "NO_COLOR" not in os.environ
        and os.environ.get("TERM") != "dumb"
    )


def literal_console(stream: TextIO | None = None) -> Console:
    return Console(
        file=stream,
        color_system="auto" if supports_style(stream or sys.stdout) else None,
        markup=False,
        emoji=False,
        highlight=False,
        soft_wrap=True,
    )


def heading_parts(message: str, style: str) -> list[tuple[str, str]]:
    label, separator, detail = message.partition(":")
    return [(style, label), ("", separator + detail)]


def _status_parts(line: str) -> Iterator[tuple[str, str]]:
    if not line:
        yield "", ""
    elif not line.startswith(" "):
        yield "bold", line
    elif line.startswith("    "):
        yield "", line
    else:
        yield from _row_parts(line, STATUS_LABEL_WIDTH)


def _row_parts(line: str, width: int) -> Iterator[tuple[str, str]]:
    label = line[: 2 + width]
    yield "bold" if label.strip() else "", label
    yield "", line[2 + width :]


def progress_parts(line: str) -> Iterator[tuple[str, str]]:
    if line.startswith("  "):
        yield from _row_parts(line, PROGRESS_LABEL_WIDTH)
    else:
        title, separator, address = line.partition(" · ")
        yield "bold", title
        yield "", separator + address


_progress_line_active: ContextVar[bool] = ContextVar(
    "tourctl_progress_line_active", default=False
)


def _finish_progress_line() -> None:
    if _progress_line_active.get():
        print("", flush=True)
        _progress_line_active.set(False)


def _write_progress(update: OperationOutput) -> None:
    message, transfer = update.text, update.live

    if update.live_only and not sys.stdout.isatty():
        return

    if _progress_line_active.get() and not transfer:
        _finish_progress_line()

    if sys.stdout.isatty():
        console = literal_console(sys.stdout)

        if not transfer and not message.startswith("  "):
            console.print()

        if transfer:
            sys.stdout.write("\r")
            sys.stdout.flush()
            console.print(_rich_text(progress_parts(message)), end="")
        else:
            console.print(_rich_text(progress_parts(message)))
    else:
        print(message, flush=True)

    _progress_line_active.set(transfer and sys.stdout.isatty())


progress_writer: ContextVar[Callable[[OperationOutput], None]] = ContextVar(
    "tourctl_progress_writer", default=_write_progress
)


def _report_rows(lines: list[str]) -> Iterator[tuple[str, str]]:
    for line in lines:
        yield "", "\n"

        if line.startswith("  "):
            yield from _row_parts(line, LABEL_WIDTH)
        else:
            yield "", line


def _page_parts(line: str, *, success: str) -> Iterator[tuple[str, str]]:
    summary = _PAGE_SUMMARY.match(line)
    if summary is None:
        yield "", line
        return

    yield success, summary.group()
    yield "", line[summary.end() :]


def _titled_parts(
    title: str,
    lines: list[str],
    rows: Callable[[str], Iterable[tuple[str, str]]],
) -> Iterator[tuple[str, str]]:
    label, separator, detail = title.partition(" · ")
    yield "bold", label
    yield "", separator + detail

    for line in lines:
        yield "", "\n"
        yield from rows(line)


def _run_parts(line: str) -> Iterator[tuple[str, str]]:
    label, separator, value = line.partition(":")
    yield "bold" if separator else "", label
    yield "", separator + value


def _explain_parts(line: str, *, success: str) -> Iterator[tuple[str, str]]:
    if line.startswith("Incomplete preference list: "):
        yield success.replace("green", "red"), line
    elif line.startswith("Complete preference list: "):
        yield success, line
    else:
        yield from _status_parts(line)


def report_parts(message: str, *, success: str) -> Iterator[tuple[str, str]]:
    """Separate display labels from literal values for both terminal renderers."""
    title, *lines = message.split("\n")

    if title.startswith("AE run · "):
        yield from _titled_parts(title, lines, _run_parts)
    elif title.startswith("Key placement · "):
        yield from _titled_parts(title, lines, partial(_explain_parts, success=success))
    elif title == "Node info" or title.startswith(
        ("Node status · ", "Key placement · ")
    ):
        yield from _titled_parts(title, lines, _status_parts)
    elif title.startswith(
        (
            "AE partition",
            "AE bucket",
            "AE version",
            "Members · ",
            "Ring · ",
            "Membership diff · ",
            "Membership sync · ",
        )
    ):
        rows = partial(_page_parts, success=success)
        yield from _titled_parts(title, lines, rows)
    elif title in {
        "Written",
        "Found",
        "Deleted",
        "Write repair",
        "Join requested",
        "Drain requested",
    }:
        yield "bold" if title.endswith(" requested") else success, title
        yield from _report_rows(lines)
    elif title.startswith(("Join completed · ", "Drain completed · ")):
        label, separator, node = title.partition(" · ")
        yield success, label
        yield "", separator + node
    else:
        neutral = message == "Not found." or message.startswith("  ")
        yield "" if neutral else success, message


def _rich_text(parts: Iterable[tuple[str, str]]) -> Text:
    text = Text()

    for style, content in parts:
        text.append(content.replace("\x1b", "?"), style)

    return text


def _padded(parts: Iterable[tuple[str, str]]) -> Text:
    return Text("\n").append(_rich_text(parts)).append("\n")


def terminal_result(result: object) -> object:
    _finish_progress_line()

    if (
        not isinstance(result, str)
        or isinstance(result, JsonDocument)
        or not sys.stdout.isatty()
    ):
        return result

    return _padded(report_parts(result, success="bold green"))


def terminal_error(error: str | CycloptsError) -> Text:
    _finish_progress_line()

    message = str(error)
    style = "bold yellow" if message.startswith("Result unknown:") else "bold red"
    return _padded(heading_parts(message, style))
