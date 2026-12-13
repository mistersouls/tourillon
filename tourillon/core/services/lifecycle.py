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
import contextlib
import contextvars
import ssl
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from itertools import chain
from pathlib import Path
from typing import Any

from tourillon.core.ae.goal import Goal, GoalKind
from tourillon.core.ae.reconciler import AeReconciler
from tourillon.core.config import TourillonConfig
from tourillon.core.exceptions import (
    BootstrapError,
    DrainError,
    JoinError,
    StartupError,
)
from tourillon.core.gossip.bootstrapper import GossipBootstrapper
from tourillon.core.gossip.gossiper import Gossiper, GossipStats
from tourillon.core.gossip.registry import MemberRegistry
from tourillon.core.gossip.topology import RING_PHASES, TopologyManager
from tourillon.core.log import describe, logger
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.state import NodeState
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.peer.pool import PeerPool
from tourillon.core.ports import Telemetry
from tourillon.core.storage.local import LocalStore
from tourillon.core.transports.dispatcher import Dispatcher
from tourillon.core.transports.server import EnvelopeServer
from tourlib import Serializer, ValidationError
from tourlib.constant import NODE_STATE_FILENAME
from tourlib.helpers import parse_bind
from tourlib.models.node import (
    NodeCompleted,
    NodeFailed,
    NodeHeartbeat,
    NodeOperationEvent,
    NodeProgress,
    NodeStage,
    NodeTransfer,
)
from tourlib.port import Persistence

DRAIN_SEED_LIMIT = 3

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


class NodeLifecycle:
    def __init__(
        self,
        config: TourillonConfig,
        peer_dispatcher: Dispatcher,
        client_dispatcher: Dispatcher,
        tls_server: ssl.SSLContext,
        tls_client: ssl.SSLContext,
        persistence: Persistence,
        serializer: Serializer,
        peer_pool: PeerPool,
        topologymgr: TopologyManager,
        partitioner: Partitioner,
        local_store: LocalStore,
        gossip_stats: GossipStats,
        telemetry: Telemetry,
    ) -> None:
        self._config = config
        self._persistence = persistence
        self._local_store = local_store
        self._topologymgr = topologymgr
        self._partitioner = partitioner
        self._serializer = serializer
        self._peer_pool = peer_pool
        self._tls_client = tls_client
        self._gossip_stats = gossip_stats
        self._telemetry = telemetry
        self._peer_server = EnvelopeServer(
            name="peer",
            dispatcher=peer_dispatcher,
            ssl_context=tls_server,
            telemetry=self._telemetry,
        )
        self._client_server = EnvelopeServer(
            name="client",
            dispatcher=client_dispatcher,
            ssl_context=tls_server,
            telemetry=self._telemetry,
        )
        self._gossiper = Gossiper(
            node_id=self._config.node.id,
            config=config.gossip,
            stats=gossip_stats,
            topologymgr=topologymgr,
            peer_pool=self._peer_pool,
            serializer=serializer,
            telemetry=telemetry,
        )
        self._ae_reconciler = AeReconciler(
            node_id=config.node.id,
            config=config.placement.antientropy,
            replication_factor=config.placement.replication_factor,
            local_store=self._local_store,
            partitioner=self._partitioner,
            topologymgr=topologymgr,
            peer_pool=self._peer_pool,
            serializer=self._serializer,
            telemetry=self._telemetry,
        )

        self._state_file = Path(self._config.storage.data_dir) / NODE_STATE_FILENAME
        self._join_task: asyncio.Task[Outcome] | None = None
        self._drain_task: asyncio.Task[Outcome] | None = None
        self._resume_lock = asyncio.Lock()
        self._admission_lock = asyncio.Lock()
        self._stopping = False
        self._peer_started = False
        self._client_started = False

    @property
    def ae_reconciler(self) -> AeReconciler:
        return self._ae_reconciler

    @property
    def gossiper(self) -> Gossiper:
        return self._gossiper

    def relay_gossip(self, members: list[Member], hop_limit: int, sender: str) -> None:
        self._gossiper.relay(members, hop_limit, sender)

    async def start(self, seeds: list[str] | None = None) -> None:
        logger.info("Starting node lifecycle for '%s'", self._config.node.id)
        self._stopping = False

        if seeds:
            logger.debug("Lifecycle received seed overrides: %s", seeds)
        state = await self._load_or_create_state()
        logger.info("Applying startup phase '%s'", state.phase.value)
        match state.phase:
            case MemberPhase.IDLE:
                await self._startup_idle(state, seeds)
            case MemberPhase.JOINING:
                await self._startup_joining(state, seeds)
            case MemberPhase.READY:
                await self._startup_ready(state, seeds)
            case MemberPhase.DRAINING:
                await self._startup_draining()
            case MemberPhase.FAILED:
                await self._startup_failed()
            case MemberPhase.PAUSED:
                await self._startup_paused()

        logger.info("Node lifecycle started for '%s'", self._config.node.id)

    async def stop(self) -> None:
        logger.info("Stopping node lifecycle for '%s'", self._config.node.id)

        # Fence short admissions, not watchers or startup's long-running AE.
        # No new task may appear after we take stock of the ones to cancel.
        async with self._admission_lock:
            self._stopping = True

        await self._stop_client()

        if self.is_draining():
            assert self._drain_task is not None
            self._drain_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._drain_task

        if self.is_joining():
            assert self._join_task is not None
            self._join_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._join_task

        await self._gossiper.stop()
        await self._stop_peer()
        await self._ae_reconciler.stop()
        logger.info("Node lifecycle stopped for '%s'", self._config.node.id)

    def is_joining(self) -> bool:
        return self._join_task is not None and not self._join_task.done()

    def is_draining(self) -> bool:
        return self._drain_task is not None and not self._drain_task.done()

    async def state(self) -> NodeState:
        """Return the persisted state: the authority on this node's own phase."""
        return await self._load_state()

    async def join(self, seeds: list[str] | None = None) -> MembershipOperation:
        async with self._resume_lock, self._admission_lock:
            if self._stopping:
                raise JoinError("Cannot join: node is shutting down.")

            if self.is_joining():
                logger.warning("Join operation already in progress")
                raise JoinError("Join operation already in progress.")

            if self.is_draining():
                raise JoinError("Cannot join while a drain operation is in progress.")

            state = await self._load_state()
            if state.phase not in (MemberPhase.IDLE, MemberPhase.FAILED):
                raise JoinError(
                    f"Cannot join node in phase '{state.phase.value}'; "
                    "must be 'idle' or 'failed'."
                )

            effective_seeds = seeds or state.seeds or self._config.node.seeds or []
            if not effective_seeds:
                logger.error(
                    "No seed peers provided for join operation, 'seeds' are required"
                )
                raise JoinError(
                    "No seed peers provided for join operation, 'seeds' are required."
                )

            logger.debug("Reloading node state from '%s'", self._state_file)
            joining_state = await self._transition_to(
                state,
                MemberPhase.JOINING,
                with_tokens=True,
                with_seeds=list(effective_seeds),
            )
            self._log_tokens(joining_state)
            logger.info("Triggering join operation for node '%s'", self._config.node.id)
            operation = MembershipOperation(joining_state.node_id)
            self._join_task = operation.start(
                self._perform_join(joining_state, operation),
                name="node-join",
            )

            return operation

    async def drain(self) -> MembershipOperation:
        """Admit a drain and return its independent event reader."""
        async with self._resume_lock, self._admission_lock:
            if self._stopping:
                raise DrainError("Cannot drain: node is shutting down.")

            if self.is_joining():
                raise DrainError("Cannot drain while a join operation is in progress.")

            if self.is_draining():
                raise DrainError("Drain operation already in progress.")

            state = await self._load_state()
            if state.phase != MemberPhase.READY:
                raise DrainError(
                    f"Cannot drain node in phase '{state.phase.value}'; must be 'ready'."
                )

            topology = await self._topologymgr.snapshot()
            if not len(topology.ring.drop_nodes({state.node_id})):
                raise DrainError("Cannot drain without another node on the ring.")

            state = await self._transition_to(
                state,
                MemberPhase.DRAINING,
                with_seeds=self._drain_seeds(state, topology.registry),
            )
            await self._publish_state(state)
            logger.info(
                "Drain requested for node '%s'; writes are refused from now on",
                state.node_id,
            )
            operation = MembershipOperation(state.node_id)
            self._drain_task = operation.start(
                self._perform_drain(state, operation),
                name="node-drain",
            )

            return operation

    def _generate_tokens(self) -> tuple[str, ...]:
        count = self._config.node.size.to_value()
        return tuple(hex(token) for token in self._partitioner.space.position(count))

    def _drain_seeds(self, state: NodeState, registry: MemberRegistry) -> list[str]:
        ready = (
            member.peer_address
            for member in registry
            if member.node_id != state.node_id and member.phase is MemberPhase.READY
        )
        others = (
            member.peer_address
            for member in registry
            if member.node_id != state.node_id
            and member.phase in RING_PHASES
            and member.phase is not MemberPhase.READY
        )
        seeds: list[str] = []
        for address in chain(ready, state.seeds, others):
            if address != self._config.server_peer.advertise and address not in seeds:
                seeds.append(address)
                if len(seeds) == DRAIN_SEED_LIMIT:
                    break

        return seeds

    async def _load_state(self) -> NodeState:
        raw_state = await self._persistence.load(self._state_file)
        return NodeState.from_document(raw_state)

    async def _load_or_create_state(self) -> NodeState:
        logger.debug("Loading node state from '%s'", self._state_file)

        try:
            return await self._load_state()
        except FileNotFoundError:
            logger.info("State file missing; creating default IDLE state")
            state = NodeState(
                node_id=self._config.node.id,
                phase=MemberPhase.IDLE,
                epoch=0,
            )
            await self._persistence.write(self._state_file, state.to_document())
            logger.debug("Persisted initial node state to '%s'", self._state_file)
            return state

    @staticmethod
    def _log_tokens(state: NodeState) -> None:
        logger.info("Node state epoch=%s tokens (%d):", state.epoch, len(state.tokens))
        if not state.tokens:
            logger.info("  (none)")
            return

        for idx, token in enumerate(state.tokens):
            logger.info("  %.18s (%s)", token, idx + 1)

    async def _perform_join(
        self,
        state: NodeState,
        operation: MembershipOperation,
    ) -> Outcome:
        assert state.phase == MemberPhase.JOINING
        operation.report(NodeStage.JOINING)

        await self._peer_pool.start()
        await self._gossiper.start()
        await self._publish_state(state)

        if not await self._sync_full(state):
            return await self._fail_join(
                state, operation, "Membership bootstrap failed."
            )

        operation.report(NodeStage.BOOTSTRAPPED)
        await self._publish_state(state)
        await self._ae_reconciler.start()

        operation.report(NodeStage.SYNC_IN)
        assert operation.goal is not None

        try:
            await self._ae_reconciler.sync(operation.goal)
        except Exception as exc:
            logger.exception("ae.sync_in failed: %s", exc)
            return await self._fail_join(
                state, operation, f"Replica AE sync-in failed: {describe(exc)}"
            )

        operation.report(NodeStage.SYNCED_IN)
        logger.info("ae.sync_in reached for node=%s", state.node_id)
        ready = await self._transition_to(state, MemberPhase.READY)
        await self._start_client()
        await self._publish_state(ready)
        operation.report(NodeStage.READY)

        return NodeCompleted(ready.node_id)

    async def _fail_join(
        self, state: NodeState, operation: MembershipOperation, message: str
    ) -> NodeFailed:
        failed = await self._transition_to(state, MemberPhase.FAILED)
        await self._publish_state(failed)
        operation.report(NodeStage.FAILED)
        logger.error("Join failed for node=%s: %s", state.node_id, message)
        await self._ae_reconciler.stop()
        await self._gossiper.stop()

        return NodeFailed(message)

    async def _perform_drain(
        self,
        state: NodeState,
        operation: MembershipOperation,
    ) -> Outcome:
        assert state.phase == MemberPhase.DRAINING
        operation.report(NodeStage.DRAINING)

        try:
            operation.report(NodeStage.SYNC_OUT)
            assert operation.goal is not None
            await self._ae_reconciler.sync(operation.goal)
            operation.report(NodeStage.SYNCED_OUT)
            await self._stop_client()
            state = await self._transition_to(state, MemberPhase.IDLE)
            await self._publish_state(state)
            operation.report(NodeStage.IDLE)
            await self._ae_reconciler.stop()
        except Exception as exc:
            message = f"Drain failed in phase {state.phase.name}: {describe(exc)}"
            logger.exception("node=%s: %s", state.node_id, message)
            return NodeFailed(message)

        return NodeCompleted(state.node_id)

    async def _publish_state(self, state: NodeState) -> Member:
        member = Member(
            node_id=state.node_id,
            peer_address=self._config.server_peer.advertise,
            epoch=state.epoch,
            phase=state.phase,
            tokens=state.tokens,
        )
        await self._topologymgr.apply_member(member)
        await self._gossiper.announce(member)
        return member

    async def _start_ready(self, ready_state: NodeState) -> None:
        assert ready_state.phase == MemberPhase.READY

        await self._peer_pool.start()
        if ready_state.seeds:
            await self._sync_full(ready_state)
        await self._gossiper.start()
        await self._publish_state(ready_state)
        await self._start_client()
        await self._ae_reconciler.start()

    async def _startup_idle(
        self, state: NodeState, seeds: list[str] | None = None
    ) -> None:
        await self._start_peer()
        effective_seeds = seeds or self._config.node.seeds
        if effective_seeds:
            logger.info(
                "Seed peers configured; waiting for explicit 'node join' "
                "command to transition to 'joining'"
            )
            return

        ready_state = await self._transition_to(
            state, MemberPhase.READY, with_tokens=True
        )
        self._log_tokens(ready_state)
        await self._start_ready(ready_state)

    async def _startup_joining(
        self, state: NodeState, seeds: list[str] | None = None
    ) -> None:
        await self._start_peer()
        self._log_tokens(state)

        if seeds:
            async with self._persistence.edit(self._state_file) as document:
                node = document.setdefault("node", {})
                node["seeds"] = seeds
                state = NodeState.from_document(document)

        async with self._resume_lock:
            operation = MembershipOperation(state.node_id)
            self._join_task = operation.start(
                self._perform_join(state, operation), name="node-join"
            )
            await self._join_task

    async def _startup_ready(
        self, state: NodeState, seeds: list[str] | None = None
    ) -> None:
        await self._start_peer()

        if seeds:
            async with self._persistence.edit(self._state_file) as document:
                node = document.setdefault("node", {})
                node["seeds"] = seeds
                state = NodeState.from_document(document)

        await self._start_ready(state)

    async def _startup_draining(self) -> None:
        await self._start_peer()
        state = await self._load_state()
        await self._peer_pool.start()

        if state.seeds and not await self._sync_full(state):
            logger.error(
                "Cannot resume drain before membership sync for '%s'", state.node_id
            )
            return

        await self._gossiper.start()
        await self._publish_state(state)
        await self._start_client()
        await self._ae_reconciler.start()

        async with self._resume_lock:
            operation = MembershipOperation(state.node_id)
            self._drain_task = operation.start(
                self._perform_drain(state, operation), name="node-drain"
            )
            await self._drain_task

    async def _startup_failed(self) -> None:
        await self._start_peer()

    async def _startup_paused(self) -> None:
        await self._start_peer()

    async def _start_peer(self) -> None:
        peer_addr = self._config.server_peer.bind
        logger.info("Starting peer listener on %s", peer_addr)
        try:
            host, port = parse_bind(peer_addr)
        except ValueError:
            logger.error("Invalid peer bind format: %s", peer_addr)
            raise ValidationError(
                f"Invalid server_peer.bind format. Expected 'host:port', got '{peer_addr}'"
            ) from None

        try:
            await self._peer_server.start(host, port)
        except OSError as exc:
            logger.error("Peer bind failed on %s: %s", peer_addr, exc)
            raise StartupError(
                f"cannot bind Peer listener on {peer_addr}: {exc}",
            ) from exc

        self._peer_started = True
        peer_host, peer_port = self._peer_server.endpoint
        logger.info("Peer listener started on %s:%s", peer_host, peer_port)

    async def _start_client(self) -> None:
        client_addr = self._config.server_client.bind
        logger.info("Starting client listener on %s", client_addr)
        try:
            host, port = parse_bind(client_addr)
        except ValueError:
            logger.error("Invalid client bind format: %s", client_addr)
            raise ValidationError(
                f"Invalid server_client.bind format. Expected 'host:port', got '{client_addr}'"
            ) from None

        try:
            await self._client_server.start(host, port)
        except OSError as exc:
            logger.error("Client bind failed on %s: %s", client_addr, exc)
            raise StartupError(
                f"cannot bind Client listener on {client_addr}: {exc}",
            ) from exc

        self._client_started = True
        client_host, client_port = self._client_server.endpoint
        logger.info("Client listener started on %s:%s", client_host, client_port)

    async def _stop_client(self) -> None:
        if not self._client_started:
            return
        logger.debug("Stopping client listener")
        await self._client_server.stop()
        self._client_started = False
        logger.debug("Client listener stopped")

    async def _stop_peer(self) -> None:
        if not self._peer_started:
            return
        logger.debug("Stopping peer listener")
        await self._peer_server.stop()
        self._peer_started = False
        logger.debug("Peer listener stopped")

    async def _sync_full(self, state: NodeState) -> bool:
        bootstrapper = GossipBootstrapper(
            node_id=self._config.node.id,
            serializer=self._serializer,
            tls_client=self._tls_client,
            topologymgr=self._topologymgr,
            backoff=self._config.gossip.bootstrap_retry,
        )
        try:
            ok = await bootstrapper.run(state.seeds)
            self._gossip_stats.bootstrap_ok_total += ok
            return True
        except BootstrapError as exc:
            self._gossip_stats.bootstrap_err_total += 1
            logger.error("Gossip sync full failed: %s", exc)
            return False

    async def _transition_to(
        self,
        state: NodeState,
        new_phase: MemberPhase,
        *,
        with_tokens: bool = False,
        with_seeds: list[str] | None = None,
    ) -> NodeState:
        logger.info("Transitioning node phase to '%s'", new_phase.value)

        async with self._persistence.edit(self._state_file) as document:
            node = document.setdefault("node", {})
            node["prev_phase"] = state.phase.value
            node["phase"] = new_phase.value
            node["epoch"] = state.epoch + 1

            if with_tokens:
                node["tokens"] = list(self._generate_tokens())
            if with_seeds is not None:
                node["seeds"] = with_seeds

            document["node"] = node
            logger.debug(
                "Persisted node phase transition to '%s' in '%s'",
                new_phase.value,
                self._state_file,
            )
            return NodeState.from_document(document)
