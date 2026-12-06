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

import pytest

from tests.helpers import make_envelope
from tourclient.core.services.ae import AeService
from tourclient.core.services.registry import get_service
from tourclient.exception import RequestRejectedError
from tourlib.adapter import MsgPackSerializer
from tourlib.exceptions import ResponseError
from tourlib.models.ae import (
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
)

pytestmark = pytest.mark.tourctl


class _Transport:
    def __init__(self) -> None:
        self.kind = ""
        self.document = {}
        self.response_kind = "ae.partitions.accept"
        self.response_document = {
            "observer": "node-1",
            "partitions": [],
            "cursor": None,
            "scanned": 1,
            "incomplete": False,
            "partition_count": 65536,
        }

    async def request(self, kind, document):
        self.kind, self.document = kind, document
        serializer = MsgPackSerializer()
        return make_envelope(
            kind=self.response_kind,
            payload=serializer.encode(self.response_document),
        )


def test_ae_service_is_peer_only() -> None:
    transport = _Transport()
    service = get_service(
        "ae", "peer", transport=transport, serializer=MsgPackSerializer()
    )

    assert isinstance(service, AeService)


async def test_ae_service_sends_partitions_request_and_decodes_page() -> None:
    transport = _Transport()
    service = AeService(transport, MsgPackSerializer())
    request = PartitionsRequest(first=42, last=80)

    page = await service.partitions(request)

    assert transport.kind == "ae.partitions"
    assert transport.document == request.to_dict()
    assert page == PartitionsPage.from_dict(transport.response_document)
    assert isinstance(
        get_service(
            "ae",
            "peer",
            transport=transport,
            serializer=MsgPackSerializer(),
        ),
        AeService,
    )


async def test_ae_service_maps_rejection_details() -> None:
    transport = _Transport()
    transport.response_kind = "ae.partitions.reject"
    transport.response_document = {"code": "invalid", "message": "unknown node"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown node") as exc:
        await service.partitions(PartitionsRequest())

    assert exc.value.code == "invalid"


@pytest.mark.parametrize(
    ("kind", "document", "message"),
    [
        ("ae.partitions.other", {}, "unexpected partition diagnostics response kind"),
        (
            "ae.partitions.accept",
            {"observer": "node-1"},
            "invalid ae.partitions response",
        ),
    ],
)
async def test_ae_service_rejects_bad_response(
    kind: str, document: dict[str, object], message: str
) -> None:
    transport = _Transport()
    transport.response_kind = kind
    transport.response_document = document
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(ResponseError, match=message):
        await service.partitions(PartitionsRequest())


async def test_ae_service_sends_partition_request_and_decodes_detail() -> None:
    transport = _Transport()
    transport.response_kind = "ae.partition.accept"
    expected = PartitionDetail(
        "node-1",
        PartitionRoots(42, (ReplicaRoot("node-2", bytes(24)),)),
    )
    transport.response_document = expected.to_dict()
    service = AeService(transport, MsgPackSerializer())
    request = PartitionRequest(42)

    detail = await service.partition(request)

    assert transport.kind == "ae.partition"
    assert transport.document == request.to_dict()
    assert detail == expected


async def test_ae_service_maps_partition_rejection_details() -> None:
    transport = _Transport()
    transport.response_kind = "ae.partition.reject"
    transport.response_document = {"code": "invalid", "message": "unknown partition"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown partition") as exc:
        await service.partition(PartitionRequest(42))

    assert exc.value.code == "invalid"


@pytest.mark.parametrize(
    ("kind", "document", "message"),
    [
        ("ae.partition.other", {}, "unexpected partition detail response kind"),
        (
            "ae.partition.accept",
            {"observer": "node-1"},
            "invalid ae.partition response",
        ),
    ],
)
async def test_ae_service_rejects_bad_partition_response(
    kind: str, document: dict[str, object], message: str
) -> None:
    transport = _Transport()
    transport.response_kind = kind
    transport.response_document = document
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(ResponseError, match=message):
        await service.partition(PartitionRequest(42))
