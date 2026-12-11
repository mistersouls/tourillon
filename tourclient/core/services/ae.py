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
from tourlib.envelope import Envelope
from tourlib.exceptions import ResponseError
from tourlib.models.ae import (
    BucketDetail,
    BucketListPage,
    BucketListRequest,
    BucketRequest,
    PartitionDetail,
    PartitionRequest,
    PartitionsPage,
    PartitionsRequest,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)


class AeService:
    """Request anti-entropy diagnostics from one observer node."""

    def __init__(self, transport: Transport, serializer: Serializer) -> None:
        self._transport = transport
        self._serializer = serializer

    async def partitions(self, request: PartitionsRequest) -> PartitionsPage:
        response = await self._transport.request(
            kind="aediag.partitions",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.partitions", "partition diagnostics")

        try:
            return PartitionsPage.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.partitions response: {exc}") from exc

    async def partition(self, request: PartitionRequest) -> PartitionDetail:
        response = await self._transport.request(
            kind="aediag.partition",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.partition", "partition detail")

        try:
            return PartitionDetail.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.partition response: {exc}") from exc

    async def buckets(self, request: BucketListRequest) -> BucketListPage:
        response = await self._transport.request(
            kind="aediag.buckets",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.buckets", "bucket diagnostics")

        try:
            return BucketListPage.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.buckets response: {exc}") from exc

    async def bucket(self, request: BucketRequest) -> BucketDetail:
        response = await self._transport.request(
            kind="aediag.bucket",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.bucket", "bucket detail")

        try:
            return BucketDetail.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.bucket response: {exc}") from exc

    async def versions(self, request: VersionsRequest) -> VersionsPage:
        response = await self._transport.request(
            kind="aediag.versions",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.versions", "version diagnostics")

        try:
            return VersionsPage.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.versions response: {exc}") from exc

    async def version(self, request: VersionRequest) -> VersionsPage:
        response = await self._transport.request(
            kind="aediag.version",
            document=request.to_dict(),
        )

        self._check_response(response, "aediag.version", "version detail")

        try:
            return VersionsPage.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid aediag.version response: {exc}") from exc

    def _check_response(self, response: Envelope, kind: str, description: str) -> None:
        if response.kind == f"{kind}.reject":
            raise RequestRejectedError(kind, self._details(response.payload))

        if response.kind != f"{kind}.accept":
            raise ResponseError(
                f"unexpected {description} response kind: {response.kind}"
            )

    def _details(self, payload: bytes) -> Mapping[str, object]:
        try:
            document = self._serializer.decode(payload)
        except ValueError:
            return {}

        return document if isinstance(document, Mapping) else {}
