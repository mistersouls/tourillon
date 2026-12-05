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

import sys

from cyclopts import App
from prompt_toolkit import print_formatted_text
from prompt_toolkit.formatted_text import FormattedText, fragment_list_to_text
from rich.console import Console

from tourctl.bootstrap.terminal import heading_parts, report_parts, supports_style
from tourctl.core.interactive import SessionNotice
from tourctl.core.render import JsonDocument

_IDENTITY = "bold ansicyan"
_SUCCESS = "bold ansigreen"
_WARNING = "bold ansiyellow"
_ERROR = "bold ansired"


class ConsoleOutput:
    def __init__(self) -> None:
        self._stream = sys.stdout
        self._styled = supports_style(self._stream)
        self.needs_separator = False

    def prompt(self, context: str) -> str | FormattedText:
        if not self._styled:
            return f"tourctl[{context}]> "

        return FormattedText(
            [("bold", "tourctl"), ("", "["), (_IDENTITY, context), ("", "]> ")]
        )

    def _block(self, text: FormattedText) -> None:
        if self.needs_separator:
            text.insert(0, ("", "\n"))

        if self._styled:
            # Renders above an active prompt and treats data as literal text.
            print_formatted_text(text, end="\n\n")
        else:
            print(fragment_list_to_text(text), end="\n\n")

        self.needs_separator = False

    def notice(self, event: SessionNotice) -> None:
        if event.kind in {"connected", "reconnected"}:
            self._block(
                FormattedText(
                    [("", f"{event.kind.capitalize()} to "), (_IDENTITY, event.text)]
                )
            )
        elif event.kind == "warning":
            self.message(event.text, style=_WARNING)
        else:
            self.error(event.text)

    def message(self, text: str, *, style: str = "bold") -> None:
        self._block(FormattedText(heading_parts(text, style)))

    def error(self, text: str) -> None:
        self.message(text, style=_ERROR)

    def result(self, text: str) -> None:
        if isinstance(text, JsonDocument):
            print(text)
            self.needs_separator = True
            return

        self._block(FormattedText(report_parts(text, success=_SUCCESS)))

    def help(self, app: App, command_name: str) -> None:
        # Cyclopts owns help formatting. It runs between prompts, so it can
        # render to the terminal without passing its styles through patch_stdout.
        console = (
            Console(file=self._stream) if self._styled else Console(color_system=None)
        )

        if self.needs_separator:
            console.print()

        app.help_print([command_name], console=console)
        console.print()
        self.needs_separator = False
