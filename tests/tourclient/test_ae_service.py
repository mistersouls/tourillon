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
    BucketDetail,
    BucketEntry,
    BucketListPage,
    BucketListRequest,
    BucketReplica,
    BucketRequest,
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
    RunReport,
    RunRequest,
    VersionEntry,
    VersionReplica,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)

pytestmark = pytest.mark.tourctl


class _RunTransport:
    def __init__(self, kind: str, document: object, mode: int = 0) -> None:
        self.kind, self.document, self.mode = kind, document, mode
        self.sent = None

    async def request(self, kind, document, timeout):
        self.sent = kind, document, timeout
        return make_envelope(
            kind=self.kind,
            mode=self.mode,
            payload=MsgPackSerializer().encode(self.document),
        )


async def test_run_service_sends_timeout_and_decodes_report() -> None:
    request = RunRequest("localhost:1234", 42, 18)
    report = RunReport(
        "node-1",
        "node-2",
        request.address,
        42,
        18,
        "completed",
        "different",
        "match",
        1,
        2,
        3,
        4,
        5,
        1.0,
        None,
    )
    transport = _RunTransport("aediag.run.accept", report.to_dict())
    assert await AeService(transport, MsgPackSerializer()).run(request) == report
    assert transport.sent == ("aediag.run", request.to_dict(), 125.0)


@pytest.mark.parametrize(
    ("kind", "document", "mode", "error"),
    [
        (
            "aediag.run.reject",
            {"code": "invalid", "reason": "bad scope", "retry_after": 0.0},
            0,
            RequestRejectedError,
        ),
        ("aediag.run.reject", {}, 0, ResponseError),
        ("aediag.run.accept", {}, 0, ResponseError),
        ("aediag.run.other", {}, 0, ResponseError),
        ("aediag.run.accept", {}, 1, ResponseError),
    ],
)
async def test_run_service_rejects_bad_responses(kind, document, mode, error) -> None:
    service = AeService(_RunTransport(kind, document, mode), MsgPackSerializer())
    with pytest.raises(error):
        await service.run(RunRequest("localhost:1234", 42))


async def test_run_service_rejects_report_for_another_scope() -> None:
    report = RunReport(
        "node-1",
        "node-2",
        "localhost:1234",
        43,
        None,
        "completed",
        "match",
        "match",
        0,
        0,
        0,
        0,
        0,
        0.0,
        None,
    )
    service = AeService(
        _RunTransport("aediag.run.accept", report.to_dict()), MsgPackSerializer()
    )
    with pytest.raises(ResponseError, match="scope"):
        await service.run(RunRequest("localhost:1234", 42))


class _Transport:
    def __init__(self) -> None:
        self.kind = ""
        self.document = {}
        self.response_kind = "aediag.partitions.accept"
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

    assert transport.kind == "aediag.partitions"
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
    transport.response_kind = "aediag.partitions.reject"
    transport.response_document = {"code": "invalid", "message": "unknown node"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown node") as exc:
        await service.partitions(PartitionsRequest())

    assert exc.value.code == "invalid"


@pytest.mark.parametrize(
    ("kind", "document", "message"),
    [
        (
            "aediag.partitions.other",
            {},
            "unexpected partition diagnostics response kind",
        ),
        (
            "aediag.partitions.accept",
            {"observer": "node-1"},
            "invalid aediag.partitions response",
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
    transport.response_kind = "aediag.partition.accept"
    expected = PartitionDetail(
        "node-1",
        PartitionRoots(42, (ReplicaRoot("node-2", bytes(24)),)),
    )
    transport.response_document = expected.to_dict()
    service = AeService(transport, MsgPackSerializer())
    request = PartitionRequest(42)

    detail = await service.partition(request)

    assert transport.kind == "aediag.partition"
    assert transport.document == request.to_dict()
    assert detail == expected


async def test_ae_service_maps_partition_rejection_details() -> None:
    transport = _Transport()
    transport.response_kind = "aediag.partition.reject"
    transport.response_document = {"code": "invalid", "message": "unknown partition"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown partition") as exc:
        await service.partition(PartitionRequest(42))

    assert exc.value.code == "invalid"


async def test_ae_service_requests_bucket_page_and_detail() -> None:
    transport = _Transport()
    service = AeService(transport, MsgPackSerializer())
    cell = bytes(8) + b"\x01" + bytes(15)
    page = BucketListPage(
        "node-1",
        42,
        ("node-2",),
        (BucketEntry(18, (BucketReplica("node-2", cell),)),),
        None,
        False,
    )
    transport.response_kind = "aediag.buckets.accept"
    transport.response_document = page.to_dict()

    decoded_page = await service.buckets(BucketListRequest(42, limit=1))

    assert transport.kind == "aediag.buckets"
    assert decoded_page == page
    assert transport.document == BucketListRequest(42, limit=1).to_dict()

    detail = BucketDetail("node-1", 42, 18, page.buckets[0].replicas)
    transport.response_kind = "aediag.bucket.accept"
    transport.response_document = detail.to_dict()

    decoded_detail = await service.bucket(BucketRequest(42, 18))

    assert transport.kind == "aediag.bucket"
    assert decoded_detail == detail
    assert transport.document == BucketRequest(42, 18).to_dict()


async def test_ae_service_maps_bucket_rejection_details() -> None:
    transport = _Transport()
    transport.response_kind = "aediag.bucket.reject"
    transport.response_document = {"code": "invalid", "message": "unknown bucket"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown bucket") as exc:
        await service.bucket(BucketRequest(42, 18))

    assert exc.value.code == "invalid"


async def test_ae_service_requests_version_pages_and_details() -> None:
    transport = _Transport()
    service = AeService(transport, MsgPackSerializer())
    page = VersionsPage(
        "node-1",
        42,
        18,
        ("node-2",),
        (
            VersionEntry(
                1732900000000,
                0,
                "node-1",
                b"users",
                b"alice",
                (VersionReplica("node-2", True),),
            ),
        ),
        None,
        False,
    )
    request = VersionsRequest(42, 18, namespace="users", limit=1)
    transport.response_kind = "aediag.versions.accept"
    transport.response_document = page.to_dict()

    decoded_page = await service.versions(request)

    assert transport.kind == "aediag.versions"
    assert transport.document == request.to_dict()
    assert decoded_page == page

    detail_request = VersionRequest(42, 1732900000000, 0, "node-1")
    transport.response_kind = "aediag.version.accept"

    decoded_detail = await service.version(detail_request)

    assert transport.kind == "aediag.version"
    assert transport.document == detail_request.to_dict()
    assert decoded_detail == page


async def test_ae_service_maps_version_rejection_details() -> None:
    transport = _Transport()
    transport.response_kind = "aediag.versions.reject"
    transport.response_document = {"code": "invalid", "message": "unknown bucket"}
    service = AeService(transport, MsgPackSerializer())

    with pytest.raises(RequestRejectedError, match="unknown bucket") as exc:
        await service.versions(VersionsRequest(42, 18))

    assert exc.value.code == "invalid"


@pytest.mark.parametrize(
    ("kind", "document", "message"),
    [
        ("aediag.partition.other", {}, "unexpected partition detail response kind"),
        (
            "aediag.partition.accept",
            {"observer": "node-1"},
            "invalid aediag.partition response",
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
