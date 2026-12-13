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
import signal
import ssl

from tourillon.core.config import TourillonConfig
from tourillon.core.gossip.gossiper import GossipStats
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.log import logger
from tourillon.core.models.clock import HLCClock
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.partition.placement import SimplePlacementStrategy
from tourillon.core.peer.caller import Caller
from tourillon.core.peer.pool import PeerPool
from tourillon.core.ports import Telemetry, TelemetryProvider
from tourillon.core.ports.storage import StorageProvider
from tourillon.core.probe.detector import FailureDetectorProvider
from tourillon.core.services.ae import AeService
from tourillon.core.services.diagnostic import AeDiagnostics
from tourillon.core.services.gossip import GossipService
from tourillon.core.services.lifecycle import MembershipOperation, NodeLifecycle
from tourillon.core.services.status import NodeStatusReporter
from tourillon.core.services.storage import StorageService
from tourillon.core.spaces.hashspace import HashSpace
from tourillon.core.storage.local import LocalStore
from tourillon.core.transports.dispatcher import Dispatcher
from tourlib.models.ae import RunReport, RunRequest
from tourlib.models.explain import ExplainPreference, ExplainReport, ExplainRequest
from tourlib.models.members import (
    NodeListPage,
    NodeListRequest,
    SyncReport,
    SyncRequest,
    ViewPage,
    ViewRequest,
)
from tourlib.models.node import NodeInfo
from tourlib.models.status import NodeStatus
from tourlib.models.version import Address
from tourlib.models.vnodes import VNodesPage, VNodesRequest
from tourlib.port import Persistence, Serializer


class Manager:
    """Manages the Tourillon daemon lifecycle and peer server.

    Coordinates startup, shutdown, and running of the peer server
    that handles envelope-based inter-node communication.
    """

    def __init__(
        self,
        config: TourillonConfig,
        peer_dispatcher: Dispatcher,
        client_dispatcher: Dispatcher,
        tls_server: ssl.SSLContext,
        tls_client: ssl.SSLContext,
        persistence: Persistence,
        serializer: Serializer,
        storage_provider: StorageProvider,
        telemetry_provider: TelemetryProvider,
    ) -> None:
        self._config = config
        self._partitioner = Partitioner(
            hashspace=HashSpace(bits=128), pshift=17, gshift=2
        )
        self._topologymgr = TopologyManager()
        self._gossip_stats = GossipStats()
        self._storage = storage_provider.create(config.storage)
        self._telemetry = telemetry_provider.create(config.telemetry)
        self._local_store = LocalStore(
            storage=self._storage,
            partitioner=self._partitioner,
            telemetry=self._telemetry,
        )
        self._clock = HLCClock(node_id=self._config.node.id)
        self._fd_provider = FailureDetectorProvider(serializer=serializer)
        self._peer_pool = PeerPool(
            tls_ctx=tls_client,
            topologymgr=self._topologymgr,
            fd_provider=self._fd_provider,
            telemetry=self._telemetry,
            min_size=config.transport.pool.min_size,
            max_size=config.transport.pool.max_size,
            max_overflow=config.transport.pool.max_overflow,
            idle_ttl=config.transport.pool.idle_ttl,
        )
        self._placement_strategy = SimplePlacementStrategy(
            replication_factor=config.placement.replication_factor,
            topologymgr=self._topologymgr,
            partitioner=self._partitioner,
            peer_pool=self._peer_pool,
        )
        self._serializer = serializer
        self._lifecycle = NodeLifecycle(
            config=config,
            peer_dispatcher=peer_dispatcher,
            client_dispatcher=client_dispatcher,
            tls_server=tls_server,
            tls_client=tls_client,
            persistence=persistence,
            serializer=serializer,
            peer_pool=self._peer_pool,
            gossip_stats=self._gossip_stats,
            partitioner=self._partitioner,
            topologymgr=self._topologymgr,
            local_store=self._local_store,
            telemetry=self._telemetry,
        )
        self._reporter = NodeStatusReporter(
            node_id=self._config.node.id,
            address=config.server_peer.advertise,
            load_state=self._lifecycle.state,
            gossiper=self._lifecycle.gossiper,
            reconciler=self._lifecycle.ae_reconciler,
            partitioner=self._partitioner,
            topologymgr=self._topologymgr,
            replication_factor=config.placement.replication_factor,
            failure_detector=self._peer_pool.failure_detector,
        )
        self._gossip = GossipService(
            node_id=self._config.node.id,
            topologymgr=self._topologymgr,
            relay=self._lifecycle.relay_gossip,
        )
        self._store = StorageService(
            node_id=config.node.id,
            store=self._local_store,
            ae_queue=self._lifecycle.ae_reconciler.queue,
            placement=self._placement_strategy,
            caller=Caller(self._peer_pool, serializer),
            clock=self._clock,
            repair_concurrency=config.placement.repair.concurrency,
        )
        self._diagnostics = AeDiagnostics(
            node_id=config.node.id,
            tracker=self._lifecycle.ae_reconciler.tracker,
            topology=self._topologymgr,
            local_store=self._local_store,
            caller=Caller(self._peer_pool, serializer),
        )
        self._ae = AeService(
            local_store=self._local_store,
            tracker=self._lifecycle.ae_reconciler.tracker,
            gate=self._lifecycle.ae_reconciler.gate,
            concurrency=4,
        )

    @property
    def node_id(self) -> str:
        """Get the node identifier from config."""
        return self._config.node.id

    @property
    def seeds(self) -> list[str] | None:
        """Get the seed addresses from config."""
        return self._config.node.seeds

    @property
    def serializer(self) -> Serializer:
        """Get the serializer."""
        return self._serializer

    @property
    def gossip(self) -> GossipService:
        """Get the gossip service."""
        return self._gossip

    @property
    def telemetry(self) -> Telemetry:
        """Get the manager-owned telemetry instance."""
        return self._telemetry

    @property
    def store(self) -> StorageService:
        """Get the storage service."""
        return self._store

    @property
    def ae(self) -> AeService:
        """Get the AE service."""
        return self._ae

    @property
    def diagnostics(self) -> AeDiagnostics:
        """Get the read-only AE diagnostics service."""
        return self._diagnostics

    async def explain(self, request: ExplainRequest) -> ExplainReport:
        topology = await self._topologymgr.snapshot()
        if not topology.ring:
            raise ValueError("Cannot explain placement: the local ring is empty")

        address = Address(namespace=request.namespace, key=request.key)
        result = await self._placement_strategy.preference_list(
            address, topology=topology
        )
        entries = []
        for preference in result.preferences:
            member = topology.registry.get(preference.node_id)
            assert member is not None
            detector = self._peer_pool.failure_detector(member.node_id)
            probe = None
            if member.node_id != self.node_id:
                probe = detector.status().name if detector is not None else "UNKNOWN"
            entries.append(
                ExplainPreference(
                    member.node_id, member.peer_address, member.phase.name, probe
                )
            )

        return ExplainReport(
            self.node_id,
            result.placement.partition.pid,
            self._placement_strategy.replication_factor,
            tuple(entries),
        )

    async def start(self, seeds: list[str] | None = None) -> None:
        """Start the Tourillon daemon.

        :param seeds: Optional list of seed peer addresses for joining an existing cluster.
        """
        logger.info("Starting manager for node '%s'", self.node_id)
        if seeds:
            logger.debug("Startup seeds override provided: %s", seeds)
        try:
            ts = await self._local_store.timestamp()
        except Exception:
            logger.exception(
                "Failed to load latest HLC from storage for node '%s'", self.node_id
            )
            raise
        logger.info(
            "Latest persisted HLC for node '%s': wall_ms=%s counter=%s source_node=%s",
            self.node_id,
            ts.wall_ms,
            ts.counter,
            ts.node_id,
        )
        self._clock.restore(ts.wall_ms, ts.counter)
        await self._lifecycle.start(seeds=seeds)
        logger.info("Manager started for node '%s'", self.node_id)

    async def stop(self) -> None:
        logger.info("Stopping manager for node '%s'", self.node_id)
        for step in (
            self._lifecycle.stop,
            # Detached replications must settle while the peer pool and the
            # storage they depend on are still open.
            self._store.wait_complete,
            self._peer_pool.shutdown,
            self._storage.close,
            self._telemetry.close,
        ):
            try:
                await step()
            except Exception as exc:
                logger.exception(
                    "shutdown step failed: %s, reason=%s", step.__qualname__, exc
                )
        logger.info("Manager stopped for node '%s'", self.node_id)

    async def serve_forever(self, seeds: list[str] | None = None) -> None:
        """Start and serve the peer server indefinitely.

        :param seeds: Optional list of seed peer addresses for joining.
        """
        stop_requested = asyncio.Event()
        self._install_signal_handlers(stop_requested)
        try:
            started = await self._start_or_stop(stop_requested, seeds)
            if not started:
                return

            logger.info("Node '%s' is serving forever", self.node_id)
            try:
                await stop_requested.wait()
            except KeyboardInterrupt:
                logger.info(
                    "Keyboard interrupt received; shutting down node '%s'", self.node_id
                )
        finally:
            await self.stop()

    async def _start_or_stop(
        self, stop_requested: asyncio.Event, seeds: list[str] | None
    ) -> bool:
        start = asyncio.create_task(self.start(seeds=seeds), name="node-start")
        stop = asyncio.create_task(stop_requested.wait(), name="node-start-stop")

        try:
            done, _ = await asyncio.wait(
                (start, stop), return_when=asyncio.FIRST_COMPLETED
            )
            if start in done:
                await start
                return True

            return False
        finally:
            for task in (start, stop):
                if not task.done():
                    task.cancel()

            await asyncio.gather(start, stop, return_exceptions=True)

    @staticmethod
    def _install_signal_handlers(event: asyncio.Event) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, event.set)

    async def status(self) -> NodeStatus:
        return await self._reporter.status()

    async def info(self) -> NodeInfo:
        return await self._reporter.info()

    async def list_members(self, request: NodeListRequest) -> NodeListPage:
        return await self._reporter.list_members(request)

    async def vnodes(self, request: VNodesRequest) -> VNodesPage:
        return await self._reporter.vnodes(request)

    async def membership_view(self, request: ViewRequest) -> ViewPage:
        return await self._reporter.membership_view(request)

    async def sync_membership(self, request: SyncRequest) -> SyncReport:
        return await self._lifecycle.gossiper.sync_address(request.address)

    async def run_ae(self, request: RunRequest) -> RunReport:
        return await self._lifecycle.ae_reconciler.run_manual(request)

    async def join(self, seeds: list[str] | None = None) -> MembershipOperation:
        return await self._lifecycle.join(seeds=seeds)

    async def drain(self) -> MembershipOperation:
        return await self._lifecycle.drain()
