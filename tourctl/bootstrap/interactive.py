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
import re
import shlex
import signal
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager
from inspect import BoundArguments
from types import FrameType

from cyclopts import App
from cyclopts.exceptions import CycloptsError
from prompt_toolkit import PromptSession
from prompt_toolkit.completion import CompleteEvent, Completer, Completion
from prompt_toolkit.document import Document
from prompt_toolkit.enums import DEFAULT_BUFFER
from prompt_toolkit.filters import has_completions, has_focus
from prompt_toolkit.history import InMemoryHistory
from prompt_toolkit.input.base import Input
from prompt_toolkit.key_binding import KeyBindings, KeyPressEvent
from prompt_toolkit.output.base import Output
from prompt_toolkit.patch_stdout import patch_stdout

from tourclient import TourClient, client
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.terminal import progress_writer
from tourctl.core.interactive import InteractiveClientSession
from tourctl.core.peer import peer_session

_INTERACTIVE_COMMANDS = ("put", "get", "delete", "repair", "node", "ae")
_NODE_COMMANDS = ("join", "drain", "status", "list")
_AE_COMMANDS = ("partitions", "partition")
_COMMANDS_WITH_ARGUMENTS = (*(f"/{name}" for name in _INTERACTIVE_COMMANDS), "/help")
_PROMPT_COMMANDS = (*_COMMANDS_WITH_ARGUMENTS, "/exit", "/quit")


async def run_interactive(
    app: App,
    *,
    tourconf: str | None,
    context_name: str | None,
) -> None:
    async with client(
        tourconf=tourconf,
        context_name=context_name,
        connect_on_enter=False,
    ) as tour:
        if not isinstance(tour, TourClient):
            raise RuntimeError("Interactive mode requires a TourClient session")

        output = ConsoleOutput()
        shell = InteractiveClientSession(tour, output.notice)
        prompt = _create_prompt_session()

        async with peer_session(tourconf, shell.context_name):
            with patch_stdout():
                await shell.start()

                try:
                    await _prompt_loop(app, shell, prompt, output)
                finally:
                    await shell.stop()


@contextmanager
def _peer_command_output(output: ConsoleOutput) -> Iterator[None]:
    # asyncio.Runner's default SIGINT handler cancels the main task only once.
    # Scope each Ctrl+C to the current command, including on Windows.
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    assert task is not None
    interrupted = False
    active = True

    def cancel() -> None:
        nonlocal interrupted
        if active and not interrupted:
            interrupted = True
            task.cancel()

    def interrupt(_signum: int, _frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(cancel)

    previous = signal.signal(signal.SIGINT, interrupt)
    token = progress_writer.set(output.progress)

    try:
        yield
    finally:
        active = False
        signal.signal(signal.SIGINT, previous)
        progress_writer.reset(token)
        if interrupted:
            task.uncancel()


def _create_prompt_session(
    *,
    input: Input | None = None,
    output: Output | None = None,
) -> PromptSession[str]:
    bindings = KeyBindings()

    @bindings.add("tab", filter=has_focus(DEFAULT_BUFFER) & has_completions)
    def accept_selected(event: KeyPressEvent) -> None:
        # Repeated Tab leaves ambiguous matches alone until an arrow selects one.
        buffer = event.current_buffer
        state = buffer.complete_state

        if state and state.current_completion:
            buffer.apply_completion(state.current_completion)

    return PromptSession(
        history=InMemoryHistory(),
        completer=_InteractiveCompleter(),
        key_bindings=bindings,
        complete_while_typing=False,
        input=input,
        output=output,
    )


class _InteractiveCompleter(Completer):
    def get_completions(
        self,
        document: Document,
        complete_event: CompleteEvent,
    ) -> Iterator[Completion]:
        after = document.text_after_cursor

        if after and not after[0].isspace():
            return

        line = document.text_before_cursor.lstrip()
        prefix, candidates, with_args = _completion_context(line)

        for candidate in candidates:
            if candidate.startswith(prefix):
                space = " " if not after and candidate in with_args else ""
                yield Completion(candidate[len(prefix) :] + space, display=candidate)


def _completion_context(line: str) -> tuple[str, Sequence[str], Sequence[str]]:
    nested = re.fullmatch(r"/(help\s+)?node\s+(\S*)", line)
    if nested:
        return nested[2], _NODE_COMMANDS, () if nested[1] else _NODE_COMMANDS

    nested = re.fullmatch(r"/(help\s+)?ae\s+(\S*)", line)
    if nested:
        return nested[2], _AE_COMMANDS, () if nested[1] else _AE_COMMANDS

    topic = re.fullmatch(r"/help\s+(\S*)", line)
    if topic:
        return topic[1], _INTERACTIVE_COMMANDS, ("node", "ae")

    return line, _PROMPT_COMMANDS, _COMMANDS_WITH_ARGUMENTS


async def _prompt_loop(
    app: App,
    shell: InteractiveClientSession,
    prompt: PromptSession[str],
    output: ConsoleOutput,
) -> None:
    message = output.prompt(shell.context_name)

    while True:
        try:
            line = await prompt.prompt_async(message)
        except EOFError:
            return
        except KeyboardInterrupt:
            output.needs_separator = True
            continue

        if not await _dispatch_line(app, shell, line, output):
            return


async def _dispatch_line(
    app: App,
    shell: InteractiveClientSession,
    line: str,
    output: ConsoleOutput,
) -> bool:
    output.needs_separator = True

    try:
        tokens = _split_line(line)
    except ValueError as exc:
        output.error(f"Invalid command syntax: {exc}")
        return True

    if not tokens:
        return True
    if not tokens[0].startswith("/"):
        output.error("Commands must start with '/'. Use /help to list commands.")
        return True

    name = tokens[0][1:]
    arguments = tokens[1:]
    if name in {"exit", "quit"}:
        return False
    if name == "help":
        return await _show_help(app, shell, arguments, output)
    if name not in _INTERACTIVE_COMMANDS:
        output.error(f"Unknown command '/{name}'. Use /help to list commands.")
        return True
    if _has_context_option(arguments):
        output.error(
            "The context is fixed for this session; omit --tourconf and --context."
        )
        return True

    await _run_command(app, shell, name, [name, *arguments], output)
    return True


def _split_line(line: str) -> list[str]:
    lexer = shlex.shlex(line, posix=True)
    lexer.whitespace_split = True
    lexer.escape = ""
    return list(lexer)


async def _show_help(
    app: App,
    shell: InteractiveClientSession,
    arguments: Sequence[str],
    output: ConsoleOutput,
) -> bool:
    if not arguments:
        output.message(
            "Interactive commands: /put, /get, /delete, /repair, /node, /ae, /help, /exit"
        )
        return True
    root, *subcommand = arguments
    if root not in _INTERACTIVE_COMMANDS or (
        subcommand
        and (
            root not in ("node", "ae")
            or len(subcommand) != 1
            or subcommand[0] not in (_NODE_COMMANDS if root == "node" else _AE_COMMANDS)
        )
    ):
        output.error("Unknown help topic. Use /help to list commands.")
        return True

    await _run_command(app, shell, root, [*arguments, "--help"], output)
    return True


def _has_context_option(arguments: Sequence[str]) -> bool:
    return any(
        item in {"--tourconf", "--context"}
        or item.startswith(("--tourconf=", "--context="))
        for item in arguments
    )


def _help_path(name: str, tokens: list[str]) -> str:
    if name == "node" and len(tokens) > 1 and tokens[1] in _NODE_COMMANDS:
        return f"node {tokens[1]}"
    if name == "ae" and len(tokens) > 1 and tokens[1] in _AE_COMMANDS:
        return f"ae {tokens[1]}"
    return name


async def _run_peer_command(
    command: Callable[..., Awaitable[str]], bound: BoundArguments, output: ConsoleOutput
) -> str | None:
    try:
        with _peer_command_output(output):
            return await command(*bound.args, **bound.kwargs)
    except (asyncio.CancelledError, KeyboardInterrupt):
        output.error("Interrupted.")
        return None


async def _run_command(
    app: App,
    shell: InteractiveClientSession,
    command_name: str,
    tokens: list[str],
    output: ConsoleOutput,
) -> None:
    try:
        if command_name in ("node", "ae") and len(tokens) == 1:
            tokens = [*tokens, "--help"]

        command, bound, _ = app.parse_args(
            tokens,
            exit_on_error=False,
            print_error=False,
            help_on_error=False,
        )

        if getattr(command, "__name__", "") == "help_print":
            output.help(app, _help_path(command_name, tokens))
            return

        if command_name in ("node", "ae"):
            result = await _run_peer_command(command, bound, output)
        else:
            result = await shell.execute(command, bound, command_name)

        if result is not None:
            output.result(result)
    except CycloptsError as exc:
        output.error(str(exc))
    except SystemExit as exc:
        if exc.code not in (None, 0):
            output.error(str(exc))
