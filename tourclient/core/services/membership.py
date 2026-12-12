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

from tourclient.core.transport import Transport
from tourclient.exception import RequestRejectedError
from tourlib import Serializer
from tourlib.envelope import Envelope
from tourlib.exceptions import ResponseError
from tourlib.models.members import (
    MEMBERSHIP_SYNC_RESPONSE_TIMEOUT,
    SyncReport,
    SyncRequest,
    ViewPage,
    ViewRequest,
)
from tourlib.models.vnodes import VNodesPage, VNodesRequest
from tourlib.validation import payload_fields, validate_text


class MembershipService:
    def __init__(self, transport: Transport, serializer: Serializer) -> None:
        self._transport = transport
        self._serializer = serializer

    async def vnodes(self, request: VNodesRequest) -> VNodesPage:
        kind = "membership.vnodes"
        data = await self._request(kind, request)

        try:
            page = VNodesPage.from_dict(data)
            page.validate_for(request)
        except (ValueError, TypeError) as exc:
            raise ResponseError(f"invalid {kind} response: {exc}") from exc

        return page

    async def view(self, request: ViewRequest) -> ViewPage:
        kind = "membership.view"
        data = await self._request(kind, request)

        try:
            page = ViewPage.from_dict(data)
            page.validate_for(request)
        except (ValueError, TypeError) as exc:
            raise ResponseError(f"invalid {kind} response: {exc}") from exc

        return page

    async def sync(self, request: SyncRequest) -> SyncReport:
        data = await self._request(
            "membership.sync", request, timeout=MEMBERSHIP_SYNC_RESPONSE_TIMEOUT
        )

        try:
            report = SyncReport.from_dict(data)

            if report.address != request.address:
                raise ValueError("report names a different peer address")
        except (ValueError, TypeError) as exc:
            raise ResponseError(f"invalid membership.sync response: {exc}") from exc

        return report

    async def _request(
        self,
        kind: str,
        request: VNodesRequest | ViewRequest | SyncRequest,
        *,
        timeout: float | None = None,
    ) -> object:
        if timeout is None:
            response = await self._transport.request(kind=kind, document=request)
        else:
            response = await self._transport.request(
                kind=kind, document=request, timeout=timeout
            )

        if response.mode != Envelope.MODE_RPC or response.kind not in (
            f"{kind}.accept",
            f"{kind}.reject",
        ):
            raise ResponseError(f"unexpected {kind} response: {response.kind}")

        try:
            data = self._serializer.decode(response.payload)

            if response.kind == f"{kind}.reject":
                details = payload_fields(data, "message")
                validate_text(details["message"], "message", nonblank=True)
                raise RequestRejectedError(kind, details)
        except (ValueError, TypeError) as exc:
            raise ResponseError(f"invalid {kind} response: {exc}") from exc

        return data
