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
import inspect
from typing import Any
from unittest.mock import AsyncMock

import pytest
from prompt_toolkit.completion import CompleteEvent
from prompt_toolkit.document import Document
from prompt_toolkit.history import InMemoryHistory
from prompt_toolkit.input import DummyInput, create_pipe_input
from prompt_toolkit.output import DummyOutput

from tourclient import KvService
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.interactive import (
    _create_prompt_session,
    _dispatch_line,
    _prompt_loop,
    _split_line,
)
from tourctl.bootstrap.main import app
from tourctl.core.interactive import (
    UNKNOWN_RESULT,
    InteractiveClientSession,
    SessionNotice,
)


class FakeProbe:
    def __init__(self, client: "FakeClient", responses: list[Any]) -> None:
        self._client = client
        self._responses = responses
        self.calls = 0

    async def ping(self, *, timeout: float) -> Any:
        assert timeout == 3.0
        self.calls += 1
        response = self._responses.pop(0)
        if isinstance(response, BaseException):
            raise response

        self._client.connected = True
        return type("Pong", (), {"node_id": response})()


class FakeClient:
    context_name = "test"
    inactivity_duration = 0.0

    def __init__(self, responses: list[Any]) -> None:
        self.connected = False
        self.probe = FakeProbe(self, responses)
        self.kv = object()
        self.closed_event = asyncio.Event()

    @property
    def is_connected(self) -> bool:
        return self.connected

    async def close(self) -> None:
        self.connected = False
        self.closed_event.set()


async def _never_sleep(_: float) -> None:
    await asyncio.Event().wait()


@pytest.mark.tourctl
def test_interactive_split_preserves_windows_paths_and_quoted_values() -> None:
    assert _split_line('/put "my key" "@C:\\data\\v.bin"') == [
        "/put",
        "my key",
        "@C:\\data\\v.bin",
    ]


@pytest.mark.tourctl
def test_interactive_prompt_has_history_and_tab_completion() -> None:
    prompt = _create_prompt_session(input=DummyInput(), output=DummyOutput())
    history = prompt.history
    assert isinstance(history, InMemoryHistory)
    history.append_string("/get ns key")
    assert list(history.load_history_strings()) == ["/get ns key"]

    completions = list(
        prompt.completer.get_completions(Document("/p"), CompleteEvent())
    )
    assert [completion.text for completion in completions] == ["ut "]

    help_completions = list(
        prompt.completer.get_completions(Document("/help g"), CompleteEvent())
    )
    assert [completion.text for completion in help_completions] == ["et"]


@pytest.mark.tourctl
@pytest.mark.parametrize(
    ("line", "cursor", "suffixes"),
    [
        ("/g", 2, ["et "]),
        ("/get", 4, [" "]),
        ("/hel", 4, ["p "]),
        ("/ex", 3, ["plain ", "it"]),
        ("/qu", 3, ["it"]),
        ("/help  g", 8, ["et"]),
        ("/g key", 2, ["et"]),
        ("/get key", 2, []),
        ("/get ", 5, []),
        ("/help get ", 10, []),
        ("/node j", 7, ["oin "]),
        ("/node l", 7, ["ist "]),
        ("/node drain", 11, [" "]),
        ("/help node d", 12, ["rain"]),
        ("/membership v", 13, ["nodes "]),
        ("/membership d", 13, ["iff "]),
        ("/membership s", 13, ["ync "]),
        ("/ae p", 5, ["artitions ", "artition "]),
        ("/ae r", 5, ["un "]),
        ("/help ae p", 10, ["artitions", "artition"]),
        ("/unknown", 8, []),
    ],
)
def test_tab_only_adds_a_missing_argument_separator(
    line: str, cursor: int, suffixes: list[str]
) -> None:
    prompt = _create_prompt_session(input=DummyInput(), output=DummyOutput())
    completions = prompt.completer.get_completions(
        Document(line, cursor), CompleteEvent()
    )
    assert [completion.text for completion in completions] == suffixes


@pytest.mark.tourctl
@pytest.mark.parametrize(
    ("keys", "expected"), [("\t\r", "/"), ("\x1b[B\tkey\r", "/put key")]
)
async def test_tab_completes_only_the_common_prefix_until_a_match_is_selected(
    keys: str,
    expected: str,
) -> None:
    with create_pipe_input() as pipe:
        prompt = _create_prompt_session(input=pipe, output=DummyOutput())
        menus = []

        def when_menu_opens(_) -> None:
            buffer = prompt.default_buffer
            state = buffer.complete_state

            if state and state.completions and not menus:
                menus.append(
                    (
                        buffer.text,
                        state.current_completion,
                        [c.display_text for c in state.completions],
                    )
                )
                pipe.send_text(keys)

        prompt.app.after_render += when_menu_opens
        result = await asyncio.wait_for(
            prompt.prompt_async(pre_run=lambda: pipe.send_text("\t")), timeout=5
        )

    assert menus == [
        (
            "/",
            None,
            [
                "/put",
                "/get",
                "/delete",
                "/repair",
                "/explain",
                "/node",
                "/ae",
                "/membership",
                "/help",
                "/exit",
                "/quit",
            ],
        )
    ]
    assert result == expected


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_reconnects_before_running_a_command() -> None:
    client = FakeClient(["node-1", "node-2"])
    messages: list[SessionNotice] = []
    session = InteractiveClientSession(client, messages.append, sleep=_never_sleep)
    calls = 0

    async def command() -> str:
        nonlocal calls
        calls += 1
        return "command result"

    try:
        await session.start()
        client.connected = False
        result = await session.execute(
            command, inspect.signature(command).bind(), "get"
        )
    finally:
        await session.stop()

    assert calls == 1
    assert result == "command result"
    assert messages == [
        SessionNotice("connected", "node-1"),
        SessionNotice("reconnected", "node-2"),
    ]


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_heartbeats_and_reconnects_before_a_command() -> None:
    client = FakeClient(["node-1", TimeoutError("stale connection"), "node-2"])
    messages: list[SessionNotice] = []
    session = InteractiveClientSession(client, messages.append, sleep=_never_sleep)

    async def command() -> str:
        return "command result"

    try:
        await session.start()
        client.inactivity_duration = 20.0
        result = await session.execute(
            command, inspect.signature(command).bind(), "get"
        )
    finally:
        await session.stop()

    assert client.probe.calls == 3
    assert messages[-1] == SessionNotice("reconnected", "node-2")
    assert result == "command result"


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_opens_after_initial_connection_failure() -> None:
    client = FakeClient([OSError("network down")])
    messages: list[SessionNotice] = []
    session = InteractiveClientSession(client, messages.append, sleep=_never_sleep)

    try:
        await session.start()
    finally:
        await session.stop()

    assert not client.is_connected
    assert any(m.kind == "error" and "Unable to reach" in m.text for m in messages)


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_closes_after_user_idle_timeout() -> None:
    client = FakeClient(["node-1"])
    now = [0.0]

    async def advance_clock(delay: float) -> None:
        now[0] += delay
        await asyncio.sleep(0)

    session = InteractiveClientSession(
        client,
        lambda _: None,
        clock=lambda: now[0],
        sleep=advance_clock,
        check_interval=1.0,
        user_idle_timeout=2.0,
    )

    try:
        await session.start()
        await asyncio.wait_for(client.closed_event.wait(), timeout=1.0)
    finally:
        await session.stop()

    assert not client.is_connected


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_does_not_send_when_reconnect_fails() -> None:
    client = FakeClient(["node-1", OSError("network down")])
    messages: list[SessionNotice] = []
    now = [0.0]
    session = InteractiveClientSession(
        client,
        messages.append,
        clock=lambda: now[0],
        sleep=_never_sleep,
    )
    calls = 0

    async def command() -> str:
        nonlocal calls
        calls += 1
        return "command result"

    try:
        await session.start()
        client.connected = False
        now[0] = 1.0
        await session.execute(command, inspect.signature(command).bind(), "put")
    finally:
        await session.stop()

    assert calls == 0
    assert messages[-1] == SessionNotice(
        "error", "Command not sent: client connection unavailable."
    )


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_session_never_replays_a_failed_write() -> None:
    client = FakeClient(["node-1", "node-2"])
    messages: list[SessionNotice] = []
    session = InteractiveClientSession(client, messages.append, sleep=_never_sleep)
    calls = 0

    async def command() -> None:
        nonlocal calls
        calls += 1
        client.connected = False
        raise SystemExit("connection lost")

    try:
        await session.start()
        await session.execute(command, inspect.signature(command).bind(), "put")
    finally:
        await session.stop()

    assert calls == 1
    assert messages[-3:] == [
        SessionNotice("error", "connection lost"),
        SessionNotice("warning", UNKNOWN_RESULT),
        SessionNotice("reconnected", "node-2"),
    ]


@pytest.mark.asyncio
@pytest.mark.tourctl
async def test_interactive_dispatch_handles_help_exit_and_context_options(
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = ConsoleOutput()
    shell = InteractiveClientSession(FakeClient([]), output.notice, sleep=_never_sleep)

    assert await _dispatch_line(app, shell, "/help", output)
    assert capsys.readouterr().out == (
        "\nInteractive commands: /put, /get, /delete, /repair, /explain, /node, /ae, /membership, /help, /exit\n\n"
    )

    assert await _dispatch_line(app, shell, "/put --context other key value", output)
    assert capsys.readouterr().out == (
        "\nThe context is fixed for this session; omit --tourconf and --context.\n\n"
    )

    assert await _dispatch_line(app, shell, "/help put", output)
    help_text = capsys.readouterr().out
    help_content = help_text.strip("\n")
    assert help_text == f"\n{help_content}\n\n"
    assert "Write a key/value pair" in help_text

    assert await _dispatch_line(app, shell, "", output)
    assert not await _dispatch_line(app, shell, "/exit", output)
    assert capsys.readouterr().out == ""


@pytest.mark.tourctl
@pytest.mark.parametrize(
    ("line", "text"),
    [
        ("/node", "Node lifecycle"),
        ("/node drain --help", "--wait"),
        ("/help node list", "--cursor"),
        ("/help node info", "ADDRESS"),
        ("/help explain", "ADDRESS"),
        ("/explain", "ADDRESS"),
        ("/help membership vnodes", "ADDRESS"),
        ("/help membership diff", "ADDRESS2"),
        ("/help membership sync", "ADDRESS2"),
        ("/membership vnodes", "ADDRESS"),
        ("/node list", "ADDRESS"),
        ("/node info", "ADDRESS"),
        ("/help node join", "--seeds"),
        ("/ae", "Replica anti-entropy diagnostics"),
        ("/ae partitions --help", "ADDRESS"),
        ("/help ae partition", "PID"),
        ("/help node bogus", "Unknown help topic"),
        ("/node join", "ADDRESS"),
        ("/node drain x --tourconf=bad", "context is fixed"),
        ("/node drain x --context other", "context is fixed"),
    ],
)
async def test_node_dispatch_and_help_do_not_connect(
    line: str, text: str, capsys: pytest.CaptureFixture[str]
) -> None:
    output = ConsoleOutput()
    shell = InteractiveClientSession(FakeClient([]), output.notice, sleep=_never_sleep)
    assert await _dispatch_line(app, shell, line, output)
    assert text.casefold() in capsys.readouterr().out.casefold()


@pytest.mark.tourctl
async def test_console_spaces_text_blocks_once_and_leaves_json_unpadded(
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = ConsoleOutput()
    client = FakeClient(["node-1", "node-2"])
    kv = AsyncMock(spec=KvService)
    kv.repair.return_value = {"issue": "repaired", "replicas": 2, "token": "abc"}
    kv.get.return_value = None
    client.kv = kv
    shell = InteractiveClientSession(client, output.notice, sleep=_never_sleep)

    try:
        await shell.start()
        assert capsys.readouterr().out == "Connected to node-1\n\n"

        assert await _dispatch_line(app, shell, "/repair abc", output)
        assert capsys.readouterr().out == (
            "\nWrite repair\n"
            "  Result           repaired\n"
            "  Replicas         2\n"
            "  Token            abc\n\n"
        )

        assert await _dispatch_line(app, shell, "/repair abc --json", output)
        assert capsys.readouterr().out == (
            '{\n  "issue": "repaired",\n  "replicas": 2,\n  "token": "abc"\n}\n'
        )

        client.connected = False
        assert await _dispatch_line(app, shell, "/get missing", output)
        assert capsys.readouterr().out == "\nReconnected to node-2\n\nNot found.\n\n"
    finally:
        await shell.stop()


@pytest.mark.tourctl
async def test_prompt_keeps_its_context_after_interrupt_and_command_errors(
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = ConsoleOutput()
    shell = InteractiveClientSession(FakeClient([]), output.notice, sleep=_never_sleep)
    prompt = _create_prompt_session(input=DummyInput(), output=DummyOutput())
    lines = AsyncMock(
        side_effect=[KeyboardInterrupt, "get", "/unknown", "/get", EOFError]
    )
    prompt.prompt_async = lines

    await _prompt_loop(app, shell, prompt, output)

    assert [call.args for call in lines.await_args_list] == [("tourctl[test]> ",)] * 5
    messages = capsys.readouterr().out
    assert "Commands must start with '/'" in messages
    assert "Unknown command '/unknown'" in messages
    assert "key" in messages.lower()
