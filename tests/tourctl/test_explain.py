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

import pytest
from prompt_toolkit.completion import CompleteEvent
from prompt_toolkit.document import Document

import tourctl.core.kv as kv_module
from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.console_output import ConsoleOutput
from tourctl.bootstrap.interactive import _dispatch_line, _InteractiveCompleter
from tourctl.bootstrap.main import app
from tourctl.bootstrap.terminal import report_parts
from tourctl.core.kv import kv_explain
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import build_envelope
from tourlib.exceptions import ResponseError
from tourlib.models.explain import ExplainPreference, ExplainReport

pytestmark = pytest.mark.tourctl


class _Transport:
    def __init__(self, kind: str, payload: object) -> None:
        self.kind = kind
        self.payload = payload
        self.last_request = None

    async def request(self, *, kind: str, document: object):
        self.last_request = (kind, document)
        assert MsgPackSerializer().decode(MsgPackSerializer().encode(document)) == {
            "namespace": document.namespace,
            "key": document.key,
        }
        return build_envelope(
            kind=self.kind,
            payload=MsgPackSerializer().encode(self.payload),
            schema_id=MsgPackSerializer().schema_id,
        )


def _report() -> ExplainReport:
    return ExplainReport(
        "A", 15, 2, (ExplainPreference("A", "localhost:1", "READY", None),)
    )


async def test_client_and_cli_explain_typed_key(monkeypatch) -> None:
    transport = _Transport("kvdiag.explain.accept", _report().to_dict())
    service = NodeService(transport, MsgPackSerializer())

    @asynccontextmanager
    async def peer(name, address, tourconf, context):
        assert (name, address) == ("node", "localhost:1")
        yield service

    monkeypatch.setattr(kv_module, "peer_service", peer)
    text = await kv_explain(
        address="localhost:1", key="42", namespace="users", key_type="int"
    )
    document = json.loads(
        await kv_explain(
            address="localhost:1",
            key="42",
            namespace="users",
            key_type="int",
            as_json=True,
        )
    )

    assert transport.last_request[0] == "kvdiag.explain"
    assert MsgPackSerializer().decode(transport.last_request[1].key) == 42
    assert document["key"] == 42
    assert document["complete"] is False
    assert "Incomplete preference list: 1/2" in text
    assert "Key placement · observer: A" in text
    parts = list(report_parts(text, success="green"))
    assert ("bold", "Key placement") in parts
    assert ("red", "Incomplete preference list: 1/2") in parts


@pytest.mark.parametrize("success", ["bold green", "bold ansigreen"])
@pytest.mark.parametrize("complete", [False, True])
def test_preference_summary_color_matches_completeness(
    success: str,
    complete: bool,
) -> None:
    status = "Complete" if complete else "Incomplete"
    summary = f"{status} preference list: 2/3"
    parts = list(
        report_parts(f"Key placement · observer: A\n{summary}", success=success)
    )

    assert (success if complete else success.replace("green", "red"), summary) in parts


async def test_complete_explain_shows_preference_summary(monkeypatch) -> None:
    report = ExplainReport(
        "A", 15, 1, (ExplainPreference("A", "localhost:1", "READY", None),)
    )
    service = NodeService(
        _Transport("kvdiag.explain.accept", report.to_dict()), MsgPackSerializer()
    )

    @asynccontextmanager
    async def peer(*args):
        yield service

    monkeypatch.setattr(kv_module, "peer_service", peer)
    text = await kv_explain(address="localhost:1", key="alice", namespace="default")

    assert "Complete preference list: 1/1" in text


@pytest.mark.parametrize(
    ("kind", "payload", "error"),
    [
        ("kvdiag.explain.reject", {"message": "empty ring"}, RequestRejectedError),
        ("kvdiag.explain.other", {}, ResponseError),
        ("kvdiag.explain.accept", {"observer": "A"}, ResponseError),
    ],
)
async def test_client_explain_rejects_bad_responses(kind, payload, error) -> None:
    service = NodeService(_Transport(kind, payload), MsgPackSerializer())
    with pytest.raises(error):
        await service.explain(namespace="n", key="k")


async def test_cli_explain_rejection_and_invalid_input(monkeypatch) -> None:
    service = NodeService(
        _Transport("kvdiag.explain.reject", {"message": "empty ring"}),
        MsgPackSerializer(),
    )

    @asynccontextmanager
    async def peer(name, address, tourconf, context):
        yield service

    monkeypatch.setattr(kv_module, "peer_service", peer)
    with pytest.raises(SystemExit, match="empty ring"):
        await kv_explain(address="a:1", key="k", namespace="n")
    with pytest.raises(SystemExit, match="Invalid KV input"):
        await kv_explain(address="a:1", key="no", namespace="n", key_type="int")


def test_explain_completion() -> None:
    completer = _InteractiveCompleter()
    results = list(completer.get_completions(Document("/exp"), CompleteEvent()))
    assert [item.text for item in results] == ["lain "]


async def test_cli_explain_reports_unreachable_peer(monkeypatch) -> None:
    @asynccontextmanager
    async def peer(name, address, tourconf, context):
        raise ConnectionRefusedError("offline")
        yield

    monkeypatch.setattr(kv_module, "peer_service", peer)
    with pytest.raises(SystemExit, match="refused"):
        await kv_explain(address="a:1", key="key", namespace="default")


async def test_interactive_explain_uses_peer_without_client_session(
    monkeypatch, capsys
) -> None:
    service = NodeService(
        _Transport("kvdiag.explain.accept", _report().to_dict()), MsgPackSerializer()
    )

    @asynccontextmanager
    async def peer(name, address, tourconf, context):
        assert (name, address) == ("node", "localhost:1")
        yield service

    monkeypatch.setattr(kv_module, "peer_service", peer)
    assert await _dispatch_line(app, None, "/explain localhost:1 key", ConsoleOutput())
    assert "Key placement · observer: A" in capsys.readouterr().out


@pytest.mark.parametrize(
    "change",
    [
        {"observer": ""},
        {"partition": True},
        {"replication_factor": 0},
        {"preferences": [dict(_report().to_dict()["preferences"][0], probe="ALIVE?")]},
        {"preferences": [], "extra": 1},
    ],
)
def test_explain_report_rejects_malformed_payload(change) -> None:
    document = _report().to_dict()
    document.update(change)
    with pytest.raises((TypeError, ValueError)):
        ExplainReport.from_dict(document)
