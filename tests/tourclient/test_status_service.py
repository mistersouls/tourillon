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

import ssl
from collections.abc import AsyncIterator
from dataclasses import dataclass

import pytest

from tests.helpers import start_envelope_server
from tests.helpers.status import make_node_status
from tourclient.core.services.registry import get_service
from tourclient.core.services.status import StatusService
from tourclient.core.transport import Transport
from tourclient.exception import RequestRejectedError
from tourillon.core.transports.server import EnvelopeServer
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import Envelope, replay_envelope
from tourlib.exceptions import ResponseError

pytestmark = pytest.mark.tourctl  # tourclient ships with tourctl


@dataclass
class _Peer:
    server: EnvelopeServer
    transport: Transport
    service: StatusService
    requests: list[Envelope]
    reply: list[tuple[str, object]]


@pytest.fixture
async def peer(
    mtls_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
) -> AsyncIterator[_Peer]:
    server_ssl, client_ssl = mtls_contexts
    serializer = MsgPackSerializer()
    requests: list[Envelope] = []
    reply: list[tuple[str, object]] = []

    async def handle(request: Envelope) -> AsyncIterator[Envelope]:
        requests.append(request)
        kind, document = reply[0]
        payload = (
            document if isinstance(document, bytes) else serializer.encode(document)
        )
        yield replay_envelope(request=request, kind=kind, payload=payload)

    server = await start_envelope_server({"node.status": handle}, server_ssl)
    host, port = server.endpoint
    transport = Transport(f"{host}:{port}", client_ssl, serializer)

    try:
        service = get_service(
            "status", "peer", transport=transport, serializer=serializer
        )
        assert isinstance(service, StatusService)
        yield _Peer(server, transport, service, requests, reply)
    finally:
        await transport.close()
        await server.stop()


async def test_status_sends_an_empty_request_and_decodes_the_report(
    peer: _Peer,
) -> None:
    report = make_node_status()
    peer.reply.append(("node.status.accept", report.to_dict()))

    assert await peer.service.status() == report
    assert [request.kind for request in peer.requests] == ["node.status"]
    assert MsgPackSerializer().decode(peer.requests[0].payload) == {}


@pytest.mark.parametrize(
    ("payload", "details"),
    [
        ({"message": "not ready"}, {"message": "not ready"}),
        (["not", "a", "mapping"], {}),
        (b"\xc1", {}),
    ],
)
async def test_status_rejection_carries_the_server_details(
    peer: _Peer, payload: object, details: dict[str, object]
) -> None:
    peer.reply.append(("node.status.reject", payload))

    with pytest.raises(RequestRejectedError) as exc:
        await peer.service.status()

    assert exc.value.details == details


@pytest.mark.parametrize(
    ("kind", "payload", "message"),
    [
        ("node.status.unknown", {}, "unexpected status response kind"),
        ("node.status.accept", {"node_id": "node-2"}, "invalid node.status response"),
    ],
)
async def test_status_rejects_unexpected_or_malformed_responses(
    peer: _Peer, kind: str, payload: object, message: str
) -> None:
    peer.reply.append((kind, payload))

    with pytest.raises(ResponseError, match=message):
        await peer.service.status()
