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
import sys
from collections.abc import Iterable, Iterator
from typing import TextIO

from cyclopts.exceptions import CycloptsError
from rich.console import Console
from rich.text import Text

from tourctl.core.kv import LABEL_WIDTH
from tourctl.core.render import JsonDocument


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


def _inspect_parts(line: str) -> Iterator[tuple[str, str]]:
    indent = len(line) - len(line.lstrip(" "))

    if indent == 2:
        section, separator, detail = line.partition("  (")
        yield "bold", section
        yield "", separator + detail
    elif line.startswith("Snapshot at:") or (indent == 4 and ":" in line):
        yield from heading_parts(line, "bold")
    else:
        yield "", line


def report_parts(message: str, *, success: str) -> Iterator[tuple[str, str]]:
    """Separate display labels from literal values for both terminal renderers."""
    title, *lines = message.split("\n")

    if title.startswith("Inspecting "):
        yield "bold", "Inspecting"
        yield "", title.removeprefix("Inspecting")

        for line in lines:
            yield "", "\n"
            yield from _inspect_parts(line)

    elif title in {"Written", "Found", "Deleted", "Write repair"}:
        yield success, title
        value_column = 2 + LABEL_WIDTH

        for line in lines:
            label = line[:value_column]
            yield "", "\n"
            yield "bold" if label.strip() else "", label
            yield "", line[value_column:]

    else:
        neutral = message == "Not found." or message.startswith("  ")
        yield "" if neutral else success, message


def _padded(parts: Iterable[tuple[str, str]]) -> Text:
    text = Text("\n")

    for style, content in parts:
        text.append(content.replace("\x1b", "?"), style)

    return text.append("\n")


def terminal_result(result: object) -> object:
    if (
        not isinstance(result, str)
        or isinstance(result, JsonDocument)
        or not sys.stdout.isatty()
    ):
        return result

    return _padded(report_parts(result, success="bold green"))


def terminal_error(error: str | CycloptsError) -> Text:
    return _padded(heading_parts(str(error), "bold red"))
