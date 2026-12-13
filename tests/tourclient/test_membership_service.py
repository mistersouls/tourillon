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

from unittest.mock import AsyncMock

import pytest

from tests.helpers import make_envelope
from tourclient import MembershipService
from tourclient.core.services.registry import get_service
from tourclient.core.transport import Transport
from tourclient.exception import RequestRejectedError
from tourlib.adapter import MsgPackSerializer
from tourlib.exceptions import ResponseError
from tourlib.models.members import (
    MEMBERSHIP_SYNC_RESPONSE_TIMEOUT,
    MemberView,
    SyncReport,
    SyncRequest,
    ViewPage,
    ViewRequest,
)
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

pytestmark = pytest.mark.tourctl


async def test_view_decodes_only_propagated_fields_and_checks_page_bounds() -> None:
    transport = AsyncMock(spec=Transport)
    codec = MsgPackSerializer()
    service = MembershipService(transport, codec)
    request = ViewRequest("b", 1)
    page = ViewPage("a", (MemberView("b", "b:2", "READY", 8, bytes(32)),), "c")
    transport.request.return_value = make_envelope(
        kind="membership.view.accept", payload=codec.encode(page.to_dict())
    )

    assert await service.view(request) == page
    transport.request.assert_awaited_once_with(kind="membership.view", document=request)

    with pytest.raises(ResponseError, match="precedes"):
        await service.view(ViewRequest("c", 1))

    bad = page.to_dict()
    bad["members"][0]["probe"] = "ALIVE"
    transport.request.return_value = make_envelope(
        kind="membership.view.accept", payload=codec.encode(bad)
    )
    with pytest.raises(ResponseError, match="expected MemberView fields"):
        await service.view(request)


async def test_peer_only_service_preserves_all_token_bits() -> None:
    transport = AsyncMock(spec=Transport)
    codec = MsgPackSerializer()
    request = VNodesRequest(1, 3)
    page = VNodesPage(
        "b", (VNodeEntry("0xffffffffffffffff0000000000000001", "a", 3, 5, 3),), 4
    )
    transport.request.return_value = make_envelope(
        kind="membership.vnodes.accept", payload=codec.encode(page.to_dict())
    )
    service = get_service("membership", "peer", transport=transport, serializer=codec)

    assert isinstance(service, MembershipService)
    assert await service.vnodes(request) == page
    transport.request.assert_awaited_once_with(
        kind="membership.vnodes", document=request
    )

    with pytest.raises(ValueError, match="not available"):
        get_service("membership", "client", transport=transport, serializer=codec)


async def test_sync_uses_response_timeout_longer_than_server_operation() -> None:
    transport = AsyncMock(spec=Transport)
    codec = MsgPackSerializer()
    request = SyncRequest("b:8001")
    report = SyncReport("a", "b", "b:8001", "completed", 0, 0, "matching", None)
    transport.request.return_value = make_envelope(
        kind="membership.sync.accept", payload=codec.encode(report.to_dict())
    )

    assert await MembershipService(transport, codec).sync(request) == report
    transport.request.assert_awaited_once_with(
        kind="membership.sync",
        document=request,
        timeout=MEMBERSHIP_SYNC_RESPONSE_TIMEOUT,
    )


@pytest.mark.parametrize(
    ("kind", "document", "error", "match"),
    [
        (
            "membership.vnodes.reject",
            {"message": "invalid limit"},
            RequestRejectedError,
            "invalid limit",
        ),
        ("node.list.accept", {}, ResponseError, "unexpected"),
        (
            "membership.vnodes.accept",
            {"observer": "a", "vnodes": [], "cursor": 2},
            ResponseError,
            "cursor",
        ),
        (
            "membership.vnodes.accept",
            {
                "observer": "a",
                "cursor": None,
                "vnodes": [
                    {
                        "token": "0x12…",
                        "node_id": "a",
                        "first_pid": 0,
                        "last_pid": 3,
                        "partitions": 4,
                    }
                ],
            },
            ResponseError,
            "32 lowercase hex digits",
        ),
    ],
)
async def test_vnodes_rejects_bad_responses(
    kind: str, document: dict, error: type[Exception], match: str
) -> None:
    transport = AsyncMock(spec=Transport)
    codec = MsgPackSerializer()
    transport.request.return_value = make_envelope(
        kind=kind, payload=codec.encode(document)
    )

    with pytest.raises(error, match=match):
        await MembershipService(transport, codec).vnodes(VNodesRequest())
