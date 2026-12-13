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

from typing import Any

from tourillon.core.exceptions import AntiEntropyRejectError
from tourillon.core.peer import PeerPool
from tourlib import Serializer
from tourlib.envelope import build_envelope
from tourlib.exceptions import ProtocolError
from tourlib.handle import DictPayload
from tourlib.models.node import NodeInfo, NodeInfoRequest
from tourlib.transport import EnvelopeClient


async def identify_peer(
    client: EnvelopeClient, serializer: Serializer
) -> tuple[str, str]:
    request = build_envelope(
        kind="node.info",
        payload=serializer.encode(NodeInfoRequest().to_dict()),
        schema_id=serializer.schema_id,
    )
    response = await client.request(request)

    if response.kind != "node.info.accept" or response.mode != request.mode:
        raise ProtocolError(f"unexpected node.info response: {response.kind}")

    info = NodeInfo.from_dict(serializer.decode(response.payload))

    return info.node_id, info.address


class Caller:
    def __init__(
        self,
        peer_pool: PeerPool,
        serializer: Serializer,
        *,
        client: EnvelopeClient | None = None,
    ) -> None:
        self._pool = peer_pool
        self._serializer = serializer
        self._client = client

    async def rpc(self, peer: str, kind: str, payload: DictPayload) -> dict[str, Any]:
        request = build_envelope(
            kind=kind,
            payload=self._serializer.encode(payload.to_dict()),
            schema_id=self._serializer.schema_id,
        )
        if self._client is not None:
            resp = await self._client.request(request)
        else:
            async with self._pool.lease(peer) as client:
                resp = await client.request(request)

        if resp.mode != request.mode:
            raise ProtocolError(f"unexpected response mode for {kind!r} request")

        if resp.kind == f"{kind}.accept":
            data = self._serializer.decode(resp.payload)
            if not isinstance(data, dict):
                raise ProtocolError(f"invalid response payload for {kind!r} request")

            return data

        if resp.kind == f"{kind}.reject":
            raise AntiEntropyRejectError.from_dict(
                self._serializer.decode(resp.payload)
            )

        raise ProtocolError(
            f"unexpected response kind '{resp.kind}' for {kind!r} request"
        )
