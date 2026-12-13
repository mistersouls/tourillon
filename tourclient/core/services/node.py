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

from collections.abc import AsyncGenerator, Mapping
from contextlib import aclosing
from typing import Any, Literal

from tourclient.core import Transport
from tourclient.exception import RequestRejectedError
from tourlib import Serializer
from tourlib.envelope import Envelope
from tourlib.exceptions import ResponseError
from tourlib.models.explain import ExplainReport, ExplainRequest
from tourlib.models.members import NodeListPage, NodeListRequest
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeCompleted,
    NodeFailed,
    NodeHeartbeat,
    NodeInfo,
    NodeInfoRequest,
    NodeOperationEvent,
    NodeProgress,
    NodeRejected,
    NodeStage,
    NodeTransfer,
    decode_node_event,
)

_ADMISSION = ("accept", "reject")
_AFTER_ACCEPT = ("progress", "transfer", "heartbeat", "completed", "failed")
_STAGES = {
    "join": frozenset(
        {
            NodeStage.JOINING,
            NodeStage.BOOTSTRAPPED,
            NodeStage.SYNC_IN,
            NodeStage.SYNCED_IN,
            NodeStage.READY,
            NodeStage.FAILED,
        }
    ),
    "drain": frozenset(
        {NodeStage.DRAINING, NodeStage.SYNC_OUT, NodeStage.SYNCED_OUT, NodeStage.IDLE}
    ),
}


class NodeService:
    def __init__(self, transport: Transport, serializer: Serializer) -> None:
        self._transport = transport
        self._serializer = serializer

    async def explain(self, *, namespace: Any, key: Any) -> ExplainReport:
        query = ExplainRequest(
            namespace=self._serializer.encode(namespace),
            key=self._serializer.encode(key),
        )
        response = await self._transport.request(kind="kvdiag.explain", document=query)
        if response.mode != Envelope.MODE_RPC:
            raise ResponseError("invalid kvdiag.explain response mode")
        if response.kind == "kvdiag.explain.reject":
            raise RequestRejectedError(
                "kvdiag.explain", self._details(response.payload)
            )
        if response.kind != "kvdiag.explain.accept":
            raise ResponseError(f"unexpected kvdiag.explain response: {response.kind}")

        try:
            return ExplainReport.from_dict(self._serializer.decode(response.payload))
        except (KeyError, TypeError, ValueError) as exc:
            raise ResponseError("invalid kvdiag.explain response payload") from exc

    async def info(self) -> NodeInfo:
        response = await self._transport.request(
            kind="node.info",
            document=NodeInfoRequest().to_dict(),
        )

        if response.mode != Envelope.MODE_RPC:
            raise ResponseError("invalid node.info response mode")

        if response.kind == "node.info.reject":
            raise RequestRejectedError("node.info", self._details(response.payload))

        if response.kind != "node.info.accept":
            raise ResponseError(f"unexpected node.info response: {response.kind}")

        try:
            return NodeInfo.from_dict(self._serializer.decode(response.payload))
        except (TypeError, ValueError) as exc:
            raise ResponseError(f"invalid node.info response: {exc}") from exc

    async def list_members(self, request: NodeListRequest) -> NodeListPage:
        response = await self._transport.request(kind="node.list", document=request)

        if response.kind == "node.list.reject":
            rejection = self._decode("list", response, ("reject",))
            assert isinstance(rejection, NodeRejected)
            raise RequestRejectedError("node.list", {"message": rejection.message})

        if response.kind != "node.list.accept" or response.mode != Envelope.MODE_RPC:
            raise ResponseError(f"unexpected node.list response: {response.kind}")

        try:
            page = NodeListPage.from_dict(self._serializer.decode(response.payload))
            page.validate_for(request)
        except (ValueError, TypeError) as exc:
            raise ResponseError(f"invalid node.list response: {exc}") from exc

        return page

    def _details(self, payload: bytes) -> Mapping[str, object]:
        try:
            document = self._serializer.decode(payload)
        except (TypeError, ValueError):
            return {}

        return document if isinstance(document, Mapping) else {}

    def join(self, request: JoinRequest) -> AsyncGenerator[NodeOperationEvent]:
        """Submit once; stop at acceptance or, with wait, the terminal outcome."""
        return self._operate("join", request)

    def drain(self, request: DrainRequest) -> AsyncGenerator[NodeOperationEvent]:
        """Submit once; stop at acceptance or, with wait, the terminal outcome."""
        return self._operate("drain", request)

    def _decode(
        self, op: str, response: Envelope, allowed: tuple[str, ...]
    ) -> NodeOperationEvent:
        prefix, _, suffix = response.kind.rpartition(".")

        if prefix != f"node.{op}" or suffix not in allowed:
            raise ResponseError(f"Unexpected node {op} response kind: {response.kind}")

        if response.mode != Envelope.MODE_RPC:
            raise ResponseError(f"Invalid node {op} response mode")

        try:
            data = self._serializer.decode(response.payload)
            return decode_node_event(suffix, data)
        except (TypeError, ValueError) as exc:
            raise ResponseError(
                f"Invalid node {op} response ({suffix}): {exc}"
            ) from exc

    async def _operate(
        self, op: Literal["join", "drain"], request: JoinRequest | DrainRequest
    ) -> AsyncGenerator[NodeOperationEvent]:
        allowed = _ADMISSION
        node_id = None
        stream = self._transport.stream(kind=f"node.{op}", document=request)

        async with aclosing(stream):
            async for response in stream:
                event = self._decode(op, response, allowed)

                if isinstance(event, NodeHeartbeat):
                    continue

                if isinstance(event, NodeRejected):
                    raise RequestRejectedError(f"node.{op}", {"message": event.message})

                if isinstance(event, NodeAccepted):
                    node_id = event.node_id

                _validate_observation(op, event, node_id)

                if not request.wait or isinstance(event, (NodeFailed, NodeCompleted)):
                    break

                allowed = _AFTER_ACCEPT
                yield event
            else:
                raise ResponseError(f"node.{op} stream ended without a terminal event")

        # Release the correlation before handing the terminal event to the caller.
        yield event


def _validate_observation(
    op: Literal["join", "drain"], event: NodeOperationEvent, node_id: str | None
) -> None:
    if isinstance(event, NodeCompleted) and event.node_id != node_id:
        raise ResponseError("node operation completed on a different node")

    if isinstance(event, NodeTransfer):
        expected = "received" if op == "join" else "sent"

        if event.direction != expected:
            raise ResponseError(f"invalid transfer direction for node.{op}")

    if isinstance(event, NodeProgress) and event.stage not in _STAGES[op]:
        raise ResponseError(f"invalid stage for node.{op}: {event.stage.value}")
