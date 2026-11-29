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

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast

import pytest

from tourclient.core.services.node import NodeService
from tourclient.core.transport import Transport
from tourctl.core.nodedrain import drain
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import build_envelope
from tourlib.exceptions import ResponseError
from tourlib.models.node import DrainRequest

pytestmark = pytest.mark.tourctl


class _Transport:
    def __init__(self, kind: str, payload: object) -> None:
        self.kind = kind
        self.payload = payload
        self.calls: list[tuple[str, object]] = []

    async def request(self, kind: str, document: object):
        self.calls.append((kind, document))
        serializer = MsgPackSerializer()
        return build_envelope(
            kind=self.kind,
            payload=serializer.encode(self.payload),
            schema_id=serializer.schema_id,
        )


@asynccontextmanager
async def _context(service: NodeService) -> AsyncIterator[NodeService]:
    yield service


@pytest.mark.parametrize("kind", ["node.drain.accept", "node.drain.reject"])
async def test_node_client_drain_maps_response(kind: str) -> None:
    transport = _Transport(kind, {"message": "result"})
    service = NodeService(cast(Transport, cast(object, transport)), MsgPackSerializer())

    response = await service.drain()

    assert response.success is (kind == "node.drain.accept")
    assert response.message == "result"
    assert transport.calls == [("node.drain", DrainRequest())]


@pytest.mark.parametrize(
    ("kind", "payload"),
    [("node.other", {"message": "ok"}), ("node.drain.accept", {"message": 42})],
)
async def test_node_client_drain_rejects_invalid_response(
    kind: str, payload: object
) -> None:
    transport = _Transport(kind, payload)
    service = NodeService(cast(Transport, cast(object, transport)), MsgPackSerializer())

    with pytest.raises(ResponseError):
        await service.drain()


@pytest.mark.parametrize("kind", ["node.drain.accept", "node.drain.reject"])
async def test_drain_command_reports_result(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    transport = _Transport(kind, {"message": "result"})
    service = NodeService(cast(Transport, cast(object, transport)), MsgPackSerializer())
    monkeypatch.setattr(
        "tourctl.core.nodedrain.client", lambda *a, **k: _context(service)
    )

    if kind == "node.drain.reject":
        with pytest.raises(SystemExit, match="result"):
            await drain("node:7001", tourconf=None, context_name=None)
    else:
        assert await drain("node:7001", tourconf=None, context_name=None) == "result"


async def test_drain_command_reports_connection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @asynccontextmanager
    async def unavailable(*args, **kwargs):
        raise ConnectionRefusedError("connection refused")
        yield

    monkeypatch.setattr("tourctl.core.nodedrain.client", unavailable)
    with pytest.raises(SystemExit, match="refused the drain connection"):
        await drain("node:7001", tourconf=None, context_name=None)
