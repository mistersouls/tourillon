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

from collections.abc import AsyncIterator

from tourillon.bootstrap.deps import get_manager, peer_dispatcher
from tourlib.envelope import Envelope, replay_envelope
from tourlib.handle import DictReplier, MalformedError
from tourlib.models.members import SyncRequest, ViewRequest
from tourlib.models.vnodes import VNodesRequest


@peer_dispatcher().on("membership.vnodes")
async def vnodes(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        query = replier.decode(VNodesRequest)
    except MalformedError as exc:
        yield replay_envelope(
            kind="membership.vnodes.reject",
            request=request,
            payload=manager.serializer.encode({"message": str(exc)}),
        )
        return

    page = await manager.vnodes(query)
    yield replier.reply("membership.vnodes.accept", page)


@peer_dispatcher().on("membership.view")
async def member_view(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        query = replier.decode(ViewRequest)
    except MalformedError as exc:
        yield replay_envelope(
            kind="membership.view.reject",
            request=request,
            payload=manager.serializer.encode({"message": str(exc)}),
        )
        return

    page = await manager.membership_view(query)
    yield replier.reply("membership.view.accept", page)


@peer_dispatcher().on("membership.sync")
async def sync(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        query = replier.decode(SyncRequest)
    except MalformedError as exc:
        yield replay_envelope(
            kind="membership.sync.reject",
            request=request,
            payload=manager.serializer.encode({"message": str(exc)}),
        )
        return

    report = await manager.sync_membership(query)
    yield replier.reply("membership.sync.accept", report)
