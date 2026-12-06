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
from tourillon.bootstrap.handlers import ae
from tourillon.core.exceptions import AntiEntropyRejectError
from tourlib.adapter import MsgPackSerializer
from tourlib.models.ae import (
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
)

pytestmark = pytest.mark.tourillon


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
        kind="ae.partitions",
        payload=serializer.encode(document),
    )

    responses = [response async for response in ae.partitions(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "ae.partitions.accept" if valid else "ae.partitions.reject"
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
    request = make_envelope(kind="ae.partition", payload=serializer.encode(document))

    responses = [response async for response in ae.partition(request)]

    assert len(responses) == 1
    assert responses[0].kind == (
        "ae.partition.accept" if valid else "ae.partition.reject"
    )
    assert responses[0].correlation_id == request.correlation_id
    payload = serializer.decode(responses[0].payload)
    if valid:
        assert payload["observer"] == "observer"
        assert payload["partition"]["pid"] == 42
        assert diagnostics.request == PartitionRequest(42)
    else:
        assert payload["code"] == AntiEntropyRejectError.INVALID
