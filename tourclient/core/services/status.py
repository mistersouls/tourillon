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

from collections.abc import Mapping

from tourclient.core.transport import Transport
from tourclient.exception import RequestRejectedError
from tourlib import Serializer
from tourlib.exceptions import ResponseError
from tourlib.models.status import NodeStatus, StatusRequest


class StatusService:
    """Application service reporting the state of the node it is connected to."""

    def __init__(self, transport: Transport, serializer: Serializer) -> None:
        self._transport = transport
        self._serializer = serializer

    async def status(self) -> NodeStatus:
        response = await self._transport.request(
            kind="node.status",
            document=StatusRequest().to_dict(),
        )

        if response.kind == "node.status.reject":
            raise RequestRejectedError("node.status", self._details(response.payload))

        if response.kind != "node.status.accept":
            raise ResponseError(f"unexpected status response kind: {response.kind}")

        try:
            return NodeStatus.from_dict(self._serializer.decode(response.payload))
        except ValueError as exc:
            raise ResponseError(f"invalid node.status response: {exc}") from exc

    def _details(self, payload: bytes) -> Mapping[str, object]:
        try:
            document = self._serializer.decode(payload)
        except ValueError:
            return {}

        return document if isinstance(document, Mapping) else {}
