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

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import (
    NODE_DRAIN_ERROR_PROFILE,
    NODE_JOIN_ERROR_PROFILE,
    handle_error,
)
from tourctl.core.kv import LABEL_WIDTH
from tourctl.core.peer import peer_service, status_command
from tourlib.exceptions import EnvelopeError, ResponseError
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeCompleted,
    NodeFailed,
    NodeOperationEvent,
    NodeProgress,
    NodeStage,
    NodeTransfer,
)
from tourlib.utils.format import human_bytes

type Operation = Literal["join", "drain"]
PROGRESS_LABEL_WIDTH = 15

_STAGE_LABELS = {
    NodeStage.JOINING: ("Phase", "JOINING"),
    NodeStage.BOOTSTRAPPED: ("Membership", "bootstrap completed"),
    NodeStage.SYNC_IN: ("Replica AE", "sync-in in progress"),
    NodeStage.SYNCED_IN: ("Replica AE", "sync-in completed"),
    NodeStage.READY: ("Phase", "READY"),
    NodeStage.FAILED: ("Phase", "FAILED"),
    NodeStage.DRAINING: ("Phase", "DRAINING"),
    NodeStage.SYNC_OUT: ("Replica AE", "sync-out in progress"),
    NodeStage.SYNCED_OUT: ("Replica AE", "sync-out completed"),
    NodeStage.IDLE: ("Phase", "IDLE"),
}


@dataclass(frozen=True)
class OperationOutput:
    text: str
    live: bool = False
    final: bool = False
    # Dropped by writers that cannot refresh a line in place.
    live_only: bool = False


def _pending(title: str, address: str) -> str:
    return (
        f"{title} requested\n"
        f"  {'Node address':<{LABEL_WIDTH}}{address}\n"
        f"  {'Completion':<{LABEL_WIDTH}}pending\n\n"
        f"Follow progress with {status_command(address)}"
    )


def _duration(seconds: float) -> str:
    total = int(seconds)
    hours, remainder = divmod(total, 3600)
    minutes, seconds = divmod(remainder, 60)

    if hours:
        return f"{hours}:{minutes:02}:{seconds:02}"

    return f"{minutes:02}:{seconds:02}"


def _transfer_line(event: NodeTransfer) -> str:
    action = event.direction
    details = (
        f"{human_bytes(event.bytes_transferred)} {action} · "
        f"elapsed {_duration(event.elapsed_seconds)}"
    )

    if event.idle_seconds >= 60:
        details += f" · no new data {action} for {_duration(event.idle_seconds)}"

    phase = "sync-in" if action == "received" else "sync-out"
    return f"  {'Replica AE':<{PROGRESS_LABEL_WIDTH}}{phase} · {details}"


def _render(
    event: NodeOperationEvent,
    title: str,
    address: str,
    wait: bool,
) -> OperationOutput:
    match event:
        case NodeAccepted():
            if not wait:
                return OperationOutput(_pending(title, address), final=True)

            return OperationOutput(f"{title} requested · {address}")
        case NodeProgress(stage, bytes_transferred):
            label, value = _STAGE_LABELS[stage]

            if bytes_transferred is not None:
                direction = "received" if stage is NodeStage.SYNCED_IN else "sent"
                value = f"{value} · {human_bytes(bytes_transferred)} {direction}"

            return OperationOutput(f"  {label:<{PROGRESS_LABEL_WIDTH}}{value}")
        case NodeTransfer():
            return OperationOutput(_transfer_line(event), live=True)
        case NodeCompleted(node_id):
            return OperationOutput(f"{title} completed · {node_id}", final=True)
        case NodeFailed(message):
            raise SystemExit(f"{title} failed: {message}")
        case _:
            raise ResponseError(f"Unexpected operation event: {event.kind}")


async def node_operation(
    action: Operation,
    address: str,
    *,
    seeds: set[str] | None = None,
    tourconf: str | Path | None,
    context_name: str | None,
    wait: bool,
) -> AsyncGenerator[OperationOutput]:
    submitted = False
    profile = NODE_JOIN_ERROR_PROFILE if action == "join" else NODE_DRAIN_ERROR_PROFILE

    try:
        async with peer_service("node", address, tourconf, context_name) as service:
            assert isinstance(service, NodeService)
            request = JoinRequest(tuple(sorted(seeds)) if seeds else None, wait=wait)
            events = (
                service.join(request)
                if action == "join"
                else service.drain(DrainRequest(wait=wait))
            )

            # Beyond this point a lost reply is not evidence that the node did nothing.
            submitted = True

            async with aclosing(events):
                async for event in events:
                    output = _render(event, action.capitalize(), address, wait)
                    yield output

                    if output.final:
                        return

            raise ResponseError("Operation stream ended without a result.")
    except RequestRejectedError as exc:
        raise SystemExit(f"{action.capitalize()} rejected: {exc}") from None
    except (asyncio.CancelledError, KeyboardInterrupt):
        reason = "Interrupted."
    except (OSError, KeyError, ValueError, EnvelopeError, UnknownServiceError) as exc:
        reason = handle_error(exc, context_name, profile)

    if not submitted:
        raise SystemExit(f"Command not sent: {reason}") from None

    raise SystemExit(
        f"Result unknown: {reason} The {action} may continue on the node.\n"
        f"Check the node with {status_command(address)}"
    ) from None
