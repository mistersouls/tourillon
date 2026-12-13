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

from tourctl.bootstrap.terminal import (
    _finish_progress_line,
    literal_console,
    terminal_error,
    terminal_result,
)
from tourctl.bootstrap.usecases.ae import ae_app
from tourctl.bootstrap.usecases.kv import delete, explain, get, put, repair
from tourctl.bootstrap.usecases.membership import membership_app
from tourctl.bootstrap.usecases.node import node_app
from tourctl.bootstrap.usecases.probe import probe_app
from tourctl.core.render import JsonDocument

app = App(
    name="tourctl",
    help="Tourillon operator and client commands.",
    console=literal_console(),
    result_action=(terminal_result, "print_non_int_sys_exit"),
)
app.command(probe_app, name="probe")
app.command(node_app, name="node")
app.command(membership_app, name="membership")
app.command(ae_app, name="ae")
app.command(put, name="put")
app.command(get, name="get")
app.command(explain, name="explain")
app.command(delete, name="delete")
app.command(repair, name="repair")


@app.default
async def interactive(
    tourconf: str | None = None,
    context: str | None = None,
) -> None:
    """Open the interactive console when attached to a terminal."""
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        app.help_print()
        return

    from tourctl.bootstrap.interactive import run_interactive

    await run_interactive(
        app,
        tourconf=tourconf,
        context_name=context,
    )


def main(tokens: list[str] | None = None) -> None:
    """Present one-shot command results on their destination terminal."""
    errors = literal_console(sys.stderr)

    try:
        app(
            tokens,
            console=literal_console(sys.stdout),
            error_console=errors,
            error_formatter=terminal_error if sys.stderr.isatty() else None,
        )
    except SystemExit as exc:
        _finish_progress_line()

        if (
            isinstance(exc.code, JsonDocument)
            or not isinstance(exc.code, str)
            or not sys.stderr.isatty()
        ):
            raise

        errors.print(terminal_error(exc.code))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
