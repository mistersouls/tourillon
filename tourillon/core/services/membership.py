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
import contextvars
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

from tourillon.core.ae.goal import Goal, GoalKind
from tourillon.core.log import describe, logger
from tourlib.models.node import (
    NodeCompleted,
    NodeFailed,
    NodeHeartbeat,
    NodeOperationEvent,
    NodeProgress,
    NodeStage,
    NodeTransfer,
)

type Outcome = NodeCompleted | NodeFailed

_SYNC_GOALS: dict[NodeStage, GoalKind] = {
    NodeStage.SYNC_IN: "sync_in",
    NodeStage.SYNC_OUT: "sync_out",
}


class MembershipOperation:
    """One accepted request, with an optional, independent, single reader."""

    def __init__(
        self, node_id: str, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._node_id = node_id
        self._clock = clock
        # Set only while the operation synchronizes replicas.
        self.goal: Goal | None = None
        # Each milestone is reached at most once. Even an absent reader must
        # never stall the lifecycle or prevent delivery of its terminal outcome.
        self._events = asyncio.Queue[NodeProgress | Outcome](maxsize=len(NodeStage) + 1)

    def report(self, stage: NodeStage) -> None:
        kind = _SYNC_GOALS.get(stage)
        bytes_transferred = None

        if stage in (NodeStage.SYNCED_IN, NodeStage.SYNCED_OUT):
            if self.goal is None:
                raise RuntimeError("sync completion reported without an active goal")

            bytes_transferred = self.goal.snapshot().bytes_transferred

        self.goal = None if kind is None else Goal(kind, clock=self._clock)
        self._events.put_nowait(NodeProgress(stage, bytes_transferred))

    def transfer_progress(self) -> NodeTransfer | None:
        goal = self.goal

        if goal is None:
            return None

        snapshot = goal.snapshot()

        return NodeTransfer(
            direction="received" if goal.kind == "sync_in" else "sent",
            bytes_transferred=snapshot.bytes_transferred,
            elapsed_seconds=snapshot.elapsed_seconds,
            idle_seconds=snapshot.idle_seconds,
        )

    async def events(self, interval: float) -> AsyncIterator[NodeOperationEvent]:
        """Observe without owning or cancelling the underlying operation."""
        while True:
            try:
                async with asyncio.timeout(interval):
                    event = await self._events.get()
            except TimeoutError:
                yield self.transfer_progress() or NodeHeartbeat()
                continue

            yield event

            if isinstance(event, (NodeCompleted, NodeFailed)):
                return

    def start(
        self, work: Coroutine[Any, Any, Outcome], *, name: str
    ) -> asyncio.Task[Outcome]:
        # Long-lived loops started by the operation must not inherit the
        # triggering request's context (in particular, its trace span).
        context = contextvars.Context()
        task = asyncio.create_task(work, name=name, context=context)
        task.add_done_callback(self._finished, context=context)
        return task

    def _finished(self, task: asyncio.Task[Outcome]) -> None:
        try:
            outcome = task.result()
        except asyncio.CancelledError:
            outcome = NodeFailed("Node shutdown interrupted the operation.")
        except Exception as exc:
            logger.exception("%s failed for node=%s", task.get_name(), self._node_id)
            outcome = NodeFailed(describe(exc))

        self._events.put_nowait(outcome)
