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
from tourillon.core.exceptions import DrainError, JoinError
from tourlib.envelope import Envelope, replay_envelope
from tourlib.handle import DictReplier, MalformedError
from tourlib.models.members import NodeListRequest
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeInfoRequest,
    NodeOperationEvent,
    NodeRejected,
)
from tourlib.models.status import StatusRequest
from tourlib.port import Serializer

dispatcher = peer_dispatcher()
_HEARTBEAT_SECONDS = 10.0


@dispatcher.on("node.list")
async def list_members(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        query = replier.decode(NodeListRequest)
    except MalformedError as exc:
        yield _reply(request, manager.serializer, NodeRejected(str(exc)))
        return

    page = await manager.list_members(query)
    yield replier.reply("node.list.accept", page)


@dispatcher.on("node.status")
async def status(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    serializer = manager.serializer

    try:
        DictReplier(serializer, request).decode(StatusRequest)
    except MalformedError as exc:
        yield replay_envelope(
            kind="node.status.reject",
            request=request,
            payload=serializer.encode({"message": str(exc)}),
        )
        return

    report = await manager.status()
    yield replay_envelope(
        kind="node.status.accept",
        request=request,
        payload=serializer.encode(report.to_dict()),
    )


@dispatcher.on("node.info")
async def info(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    serializer = manager.serializer

    try:
        DictReplier(serializer, request).decode(NodeInfoRequest)
    except MalformedError as exc:
        yield replay_envelope(
            kind="node.info.reject",
            request=request,
            payload=serializer.encode({"message": str(exc)}),
        )
        return

    node_info = await manager.info()
    yield replay_envelope(
        kind="node.info.accept",
        request=request,
        payload=serializer.encode(node_info.to_dict()),
    )


@dispatcher.on("node.join")
async def join(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    serializer = manager.serializer

    try:
        join_req = DictReplier(serializer, request).decode(JoinRequest)
        operation = await manager.join(list(join_req.seeds or ()))
    except (MalformedError, JoinError) as exc:
        yield _reply(request, serializer, NodeRejected(str(exc)))
        return

    yield _reply(request, serializer, NodeAccepted(manager.node_id))

    if join_req.wait:
        async for event in operation.events(_HEARTBEAT_SECONDS):
            yield _reply(request, serializer, event)


@dispatcher.on("node.drain")
async def drain(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    serializer = manager.serializer

    try:
        drain_req = DictReplier(serializer, request).decode(DrainRequest)
        operation = await manager.drain()
    except (MalformedError, DrainError) as exc:
        yield _reply(request, serializer, NodeRejected(str(exc)))
        return

    yield _reply(request, serializer, NodeAccepted(manager.node_id))

    if drain_req.wait:
        async for event in operation.events(_HEARTBEAT_SECONDS):
            yield _reply(request, serializer, event)


def _reply(
    request: Envelope,
    serializer: Serializer,
    event: NodeOperationEvent,
) -> Envelope:
    return replay_envelope(
        kind=f"{request.kind}.{event.kind}",
        request=request,
        payload=serializer.encode(event),
    )
