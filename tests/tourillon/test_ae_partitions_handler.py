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

from types import SimpleNamespace

import pytest

from tests.helpers import make_envelope
from tourillon.bootstrap.handlers import diag as ae
from tourillon.core.exceptions import AntiEntropyRejectError
from tourlib.adapter import MsgPackSerializer
from tourlib.models.ae import (
    BucketDetail,
    BucketListPage,
    BucketListRequest,
    BucketRequest,
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
    RunReport,
    RunRequest,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)

pytestmark = pytest.mark.tourillon


@pytest.mark.parametrize("valid", [True, False])
async def test_run_handler_accepts_or_rejects_payload(monkeypatch, valid) -> None:
    serializer = MsgPackSerializer()
    report = RunReport(
        "node-1",
        "node-2",
        "localhost:1234",
        42,
        None,
        "completed",
        "match",
        "match",
        0,
        0,
        0,
        0,
        0,
        0.1,
        None,
    )
    seen = []

    async def run_ae(request):
        seen.append(request)
        return report

    monkeypatch.setattr(
        ae, "get_manager", lambda: SimpleNamespace(serializer=serializer, run_ae=run_ae)
    )
    document = RunRequest("localhost:1234", 42).to_dict() if valid else {}
    request = make_envelope(kind="aediag.run", payload=serializer.encode(document))
    responses = [response async for response in ae.run(request)]
    assert len(responses) == 1
    assert responses[0].correlation_id == request.correlation_id
    assert responses[0].kind == f"aediag.run.{'accept' if valid else 'reject'}"
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload == report.to_dict()
        assert seen == [RunRequest("localhost:1234", 42)]
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID
        assert not seen


async def test_run_handler_reports_domain_rejection(monkeypatch) -> None:
    serializer = MsgPackSerializer()

    async def reject(_request):
        raise AntiEntropyRejectError(
            AntiEntropyRejectError.NOT_REPLICA, "not a replica"
        )

    monkeypatch.setattr(
        ae, "get_manager", lambda: SimpleNamespace(serializer=serializer, run_ae=reject)
    )
    request = make_envelope(
        kind="aediag.run",
        payload=serializer.encode(RunRequest("localhost:1234", 42).to_dict()),
    )
    response = [response async for response in ae.run(request)][0]
    assert response.kind == "aediag.run.reject"
    assert serializer.decode(response.payload)["reason"] == "not a replica"


class _Diagnostics:
    def __init__(self) -> None:
        self.request = None

    async def partitions(self, request: PartitionsRequest) -> PartitionsPage:
        self.request = request
        return PartitionsPage(
            "observer",
            (PartitionRoots(42, (ReplicaRoot("node-2", bytes(24)),)),),
            None,
            1,
            False,
            65536,
        )

    async def partition(self, request: PartitionRequest) -> PartitionDetail:
        self.request = request
        return PartitionDetail(
            "observer",
            PartitionRoots(42, (ReplicaRoot("node-2", bytes(24)),)),
        )

    async def buckets(self, request: BucketListRequest) -> BucketListPage:
        self.request = request
        return BucketListPage("observer", request.pid, ("node-2",), (), None, False)

    async def bucket(self, request: BucketRequest) -> BucketDetail:
        self.request = request
        return BucketDetail("observer", request.pid, request.bucket_id, ())

    async def versions(self, request: VersionsRequest) -> VersionsPage:
        self.request = request
        return VersionsPage(
            "observer", request.pid, request.bucket_id, (), (), None, False
        )

    async def version(self, request: VersionRequest) -> VersionsPage:
        self.request = request
        return VersionsPage(
            "observer", request.pid, request.wall_ms >> 10, (), (), None, False
        )


@pytest.mark.parametrize("valid", [True, False])
async def test_ae_partitions_handler_replies_accept_or_reject(
    monkeypatch: pytest.MonkeyPatch, valid: bool
) -> None:
    serializer = MsgPackSerializer()
    diagnostics = _Diagnostics()
    manager = SimpleNamespace(serializer=serializer, diagnostics=diagnostics)
    monkeypatch.setattr(ae, "get_manager", lambda: manager)
    document = PartitionsRequest(first=42, last=42).to_dict() if valid else {"pid": 42}
    request = make_envelope(
        kind="aediag.partitions",
        payload=serializer.encode(document),
    )

    responses = [response async for response in ae.partitions(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "aediag.partitions.accept" if valid else "aediag.partitions.reject"
    )
    assert responses[0].correlation_id == request.correlation_id
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["observer"] == "observer"
        assert diagnostics.request == PartitionsRequest(first=42, last=42)
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID


@pytest.mark.parametrize("valid", [True, False])
async def test_ae_partition_handler_replies_accept_or_reject(
    monkeypatch: pytest.MonkeyPatch, valid: bool
) -> None:
    serializer = MsgPackSerializer()
    diagnostics = _Diagnostics()
    manager = SimpleNamespace(serializer=serializer, diagnostics=diagnostics)
    monkeypatch.setattr(ae, "get_manager", lambda: manager)
    document = PartitionRequest(42).to_dict() if valid else {}
    request = make_envelope(
        kind="aediag.partition", payload=serializer.encode(document)
    )

    responses = [response async for response in ae.partition(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "aediag.partition.accept" if valid else "aediag.partition.reject"
    )
    assert responses[0].correlation_id == request.correlation_id
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["observer"] == "observer"
        assert payload["partition"]["pid"] == 42
        assert diagnostics.request == PartitionRequest(42)
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID


@pytest.mark.parametrize("valid", [True, False])
async def test_ae_inspect_buckets_handler_replies_accept_or_reject(
    monkeypatch: pytest.MonkeyPatch, valid: bool
) -> None:
    serializer = MsgPackSerializer()
    diagnostics = _Diagnostics()
    manager = SimpleNamespace(serializer=serializer, diagnostics=diagnostics)
    monkeypatch.setattr(ae, "get_manager", lambda: manager)
    document = BucketListRequest(42).to_dict() if valid else {}
    request = make_envelope(
        kind="aediag.buckets",
        payload=serializer.encode(document),
    )

    responses = [response async for response in ae.inspect_buckets(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "aediag.buckets.accept" if valid else "aediag.buckets.reject"
    )
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["pid"] == 42
        assert diagnostics.request == BucketListRequest(42)
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID


@pytest.mark.parametrize("valid", [True, False])
async def test_ae_inspect_bucket_handler_replies_accept_or_reject(
    monkeypatch: pytest.MonkeyPatch, valid: bool
) -> None:
    serializer = MsgPackSerializer()
    diagnostics = _Diagnostics()
    manager = SimpleNamespace(serializer=serializer, diagnostics=diagnostics)
    monkeypatch.setattr(ae, "get_manager", lambda: manager)
    document = BucketRequest(42, 18).to_dict() if valid else {}
    request = make_envelope(
        kind="aediag.bucket",
        payload=serializer.encode(document),
    )

    responses = [response async for response in ae.inspect_bucket(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "aediag.bucket.accept" if valid else "aediag.bucket.reject"
    )
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["bucket_id"] == 18
        assert diagnostics.request == BucketRequest(42, 18)
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID


@pytest.mark.parametrize(
    ("handler", "kind", "model"),
    [
        ("inspect_versions", "aediag.versions", VersionsRequest(42, 18)),
        ("inspect_version", "aediag.version", VersionRequest(42, 18, 0, "node-1")),
    ],
)
@pytest.mark.parametrize("valid", [True, False])
async def test_ae_version_handlers_reply_accept_or_reject(
    monkeypatch: pytest.MonkeyPatch,
    handler: str,
    kind: str,
    model: VersionsRequest | VersionRequest,
    valid: bool,
) -> None:
    serializer = MsgPackSerializer()
    diagnostics = _Diagnostics()
    monkeypatch.setattr(
        ae,
        "get_manager",
        lambda: SimpleNamespace(serializer=serializer, diagnostics=diagnostics),
    )
    document = model.to_dict() if valid else {}
    request = make_envelope(kind=kind, payload=serializer.encode(document))

    responses = [response async for response in getattr(ae, handler)(request)]

    assert len(responses) == 1
    assert responses[0].kind == f"{kind}.{'accept' if valid else 'reject'}"
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["observer"] == "observer"
        assert diagnostics.request == model
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID
