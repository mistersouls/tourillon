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
import time
from dataclasses import dataclass, field

from tourillon.core.ae.goal import Goal
from tourillon.core.ae.sync import PeerSync, SessionLimits, SessionTally, SyncProgress
from tourillon.core.ae.tracker import ViewTracker
from tourillon.core.ae.view import ReplicaView
from tourillon.core.exceptions import (
    AntiEntropyRejectError,
    BudgetSpentError,
    ViewChangedError,
)
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.log import describe, logger
from tourillon.core.models.config import AeConfig
from tourillon.core.peer.caller import Caller, identify_peer
from tourillon.core.peer.pool import PeerPool
from tourillon.core.storage.local import LocalStore
from tourlib import Serializer
from tourlib.exceptions import EnvelopeError
from tourlib.models.ae import AE_RUN_TIMEOUT, RunReport, RunRequest
from tourlib.transport import EnvelopeClient

_RUN_ERRORS = (
    AntiEntropyRejectError,
    BudgetSpentError,
    ViewChangedError,
    EnvelopeError,
    OSError,
    TimeoutError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
)


@dataclass
class _RunState:
    peer: str | None = None
    before: str = "unknown"
    after: str = "unknown"
    tally: SessionTally = field(default_factory=SessionTally)


class ManualRunner:
    """One bounded, explicit session; no sweep checkpoints or peer backoff."""

    def __init__(
        self,
        node_id: str,
        config: AeConfig,
        store: LocalStore,
        tracker: ViewTracker,
        topology: TopologyManager,
        pool: PeerPool,
        serializer: Serializer,
        gate: asyncio.Event,
    ) -> None:
        self._node_id = node_id
        self._config = config
        self._store = store
        self._tracker = tracker
        self._topology = topology
        self._pool = pool
        self._serializer = serializer
        self._gate = gate
        self._active = 0

    async def run(self, request: RunRequest) -> RunReport:
        started = time.monotonic()
        state = _RunState()
        error = None

        try:
            if self._active >= self._config.concurrency:
                raise RuntimeError("manual AE capacity exceeded")

            self._active += 1
            try:
                async with asyncio.timeout(AE_RUN_TIMEOUT):
                    await self._execute(request, state)
            finally:
                self._active -= 1

            result = "completed" if state.after == "match" else "incomplete"
            if result == "incomplete":
                error = "versions still differ after the bounded exchange"
        except _RUN_ERRORS as exc:
            error = describe(exc)
            result = "failed" if state.before == "unknown" else "incomplete"
            logger.warning(
                "ae.run failed node_id=%s peer=%s pid=%d error=%s",
                self._node_id,
                state.peer,
                request.pid,
                error,
            )

        tally = state.tally

        return RunReport(
            initiator=self._node_id,
            peer=state.peer,
            address=request.address,
            pid=request.pid,
            bucket=request.bucket,
            result=result,
            before=state.before,
            after=state.after,
            pulled=tally.pulled,
            pushed=tally.pushed,
            pulled_bytes=tally.pulled_bytes,
            pushed_bytes=tally.pushed_bytes,
            scanned=tally.keys_scanned,
            elapsed_seconds=time.monotonic() - started,
            error=error,
        )

    async def _execute(self, request: RunRequest, state: _RunState) -> None:
        view = self._tracker.view
        if not self._gate.is_set() or view is None:
            raise RuntimeError(
                "AE is not serving; retry after the replica view settles"
            )

        if not view.covers((request.pid,)):
            raise ValueError("unknown partition")

        if (
            request.bucket is not None
            and (request.bucket + 1) << self._store.bucket_shift >= 1 << 64
        ):
            raise ValueError("bucket exceeds the configured timestamp range")

        generation = self._topology.generation
        stale = self._tracker.stale_signal()
        cutoff = time.time_ns() // 1_000_000

        async def identify(client_: EnvelopeClient) -> tuple[str, str]:
            peer, address = await identify_peer(client_, self._serializer)
            state.peer = peer
            await self._check_replicas(view, request.pid, peer)
            return peer, address

        async with self._pool.lease_address(
            request.address, identify=identify
        ) as client:
            sync = self._session(state.peer, client, view, stale, cutoff)
            state.tally = sync.tally
            await self._exchange(sync, request, state)

            if stale.is_set() or self._topology.generation != generation:
                state.after = "unknown"
                raise ViewChangedError("manual AE verification")

    async def _check_replicas(self, view: ReplicaView, pid: int, peer: str) -> None:
        if peer == self._node_id:
            raise ValueError("two distinct peer identities are required")

        replicas = view.replicas[pid]
        if self._node_id not in replicas or peer not in replicas:
            topology = await self._topology.snapshot()
            expected = []
            for node_id in replicas:
                member = topology.registry.get(node_id)
                address = member.peer_address if member is not None else "unknown"
                expected.append(f"{node_id} ({address})")

            raise ValueError(
                "both nodes must replicate the partition; expected replicas: "
                + ", ".join(expected)
            )

    def _session(
        self,
        peer: str | None,
        client: EnvelopeClient,
        view: ReplicaView,
        stale: asyncio.Event,
        cutoff: int,
    ) -> PeerSync:
        if peer is None:
            raise RuntimeError("peer identification did not complete")

        config = self._config

        return PeerSync(
            peer=peer,
            store=self._store,
            caller=Caller(self._pool, self._serializer, client=client),
            view=view,
            limits=SessionLimits(
                config.keys_per_request,
                config.max_batch_bytes,
                config.max_repairs_per_cycle,
                config.max_keys_per_cycle,
            ),
            progress=SyncProgress(),
            stale=stale,
            cutoff_ms=cutoff,
            goal=Goal("sweep"),
        )

    @staticmethod
    async def _exchange(sync: PeerSync, request: RunRequest, state: _RunState) -> None:
        state.before = (
            "match" if await sync.matches(request.pid, request.bucket) else "different"
        )

        if state.before == "different":
            if request.bucket is None:
                await sync.sync_roots((request.pid,))
            else:
                await sync.sync_bucket(request.pid, request.bucket)

        state.after = (
            "match" if await sync.matches(request.pid, request.bucket) else "different"
        )
