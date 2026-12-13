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
import ssl
import time
from collections.abc import Callable
from typing import cast

import pytest

from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.peer.pool import PeerPool
from tourillon.core.ports.telemetry import Telemetry
from tourillon.core.probe.detector import FailureDetectorProvider
from tourillon.core.telemetry import build_noop_telemetry
from tourlib.adapter import MsgPackSerializer


class _FakeEnvelopeClient:
    created: list["_FakeEnvelopeClient"] = []

    def __init__(
        self,
        bind: str,
        tls_ctx: ssl.SSLContext,
        fd: object | None = None,
        logger: object | None = None,
        *,
        context: Callable[[], bytes] | None = None,
    ) -> None:
        self.bind = bind
        self.tls_ctx = tls_ctx
        self.fd = fd
        self.logger = logger
        self.context = context
        self.is_connected = False
        self.connect_delay = 0.0
        self.connect_calls = 0
        self.close_calls = 0
        self._last_activity = time.monotonic()
        _FakeEnvelopeClient.created.append(self)

    async def connect(self) -> None:
        self.connect_calls += 1
        if self.connect_delay > 0:
            await asyncio.sleep(self.connect_delay)
        self.is_connected = True
        self._last_activity = time.monotonic()

    async def close(self) -> None:
        self.close_calls += 1
        self.is_connected = False

    def set_failure_detector(self, fd: object) -> None:
        self.fd = fd

    @property
    def inactivity_duration(self) -> float:
        return time.monotonic() - self._last_activity


class _MemberStub:
    def __init__(self, peer_address: str) -> None:
        self.peer_address = peer_address


class _RegistryStub:
    def __init__(self, binds: dict[str, str]) -> None:
        self._binds = binds

    def get(self, node_id: str) -> _MemberStub | None:
        bind = self._binds.get(node_id)
        if bind is None:
            return None
        return _MemberStub(bind)


class _TopologyStub:
    def __init__(self, binds: dict[str, str]) -> None:
        self.registry = _RegistryStub(binds)


class _TopologyManagerStub:
    def __init__(self) -> None:
        self.binds: dict[str, str] = {
            "peer-a": "127.0.0.1:4000",
            "peer-b": "127.0.0.1:5000",
            "peer-c": "127.0.0.1:6000",
        }

    async def snapshot(self) -> _TopologyStub:
        return _TopologyStub(self.binds)


class _FakeDetector:
    def __init__(self, peer_id: str) -> None:
        self.peer_id = peer_id
        self.stop_calls = 0

    async def run(self, _client: object) -> None:
        return None

    async def stop(self) -> None:
        self.stop_calls += 1


class _FakeDetectorProvider:
    def __init__(self) -> None:
        self.created: list[_FakeDetector] = []

    def create(self, peer_id: str) -> _FakeDetector:
        detector = _FakeDetector(peer_id)
        self.created.append(detector)
        return detector


def _as_topologymgr(stub: _TopologyManagerStub) -> TopologyManager:
    return cast(TopologyManager, cast(object, stub))


@pytest.fixture
def tls_ctx() -> ssl.SSLContext:
    return ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)


@pytest.fixture
def telemetry() -> Telemetry:
    return build_noop_telemetry()


@pytest.fixture
def fd_provider() -> FailureDetectorProvider:
    return FailureDetectorProvider(serializer=MsgPackSerializer())


@pytest.fixture(autouse=True)
def fake_client(monkeypatch: pytest.MonkeyPatch) -> None:
    _FakeEnvelopeClient.created.clear()
    monkeypatch.setattr("tourillon.core.peer.pool.PeerClient", _FakeEnvelopeClient)


async def _acquire_fake_client(
    pool: PeerPool,
    peer: str,
) -> _FakeEnvelopeClient:
    client = await pool.acquire(peer)
    assert isinstance(client, _FakeEnvelopeClient)
    return client


def _connect_calls(client: _FakeEnvelopeClient) -> int:
    return client.connect_calls


def _close_calls(client: _FakeEnvelopeClient) -> int:
    return client.close_calls


@pytest.mark.tourillon
@pytest.mark.parametrize(
    "known,existing", [(False, False), (False, True), (True, False), (True, True)]
)
async def test_address_lease_identifies_and_respects_topology(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    known: bool,
    existing: bool,
) -> None:
    topology = _TopologyManagerStub()
    pool = PeerPool(tls_ctx, _as_topologymgr(topology), fd_provider, telemetry)
    peer_id = "peer-a" if known else "unlisted"
    discoveries = []

    async def identify(client):
        discoveries.append(client)
        return peer_id, client.bind

    try:
        async with pool.lease_address("discovered:7001", identify=identify) as first:
            assert first.bind == ("127.0.0.1:4000" if known else "discovered:7001")
            assert (peer_id in topology.binds) == known
            assert pool.failure_detector(peer_id) is not None

            if existing:
                async with pool.lease_address(
                    "another:7001", identify=identify
                ) as reused:
                    assert reused is first
                    assert not discoveries[-1].is_connected

        async with pool.lease(peer_id) as reused:
            assert reused is first

        assert discoveries[0].is_connected == (not known)
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
@pytest.mark.parametrize("cancel", [False, True])
async def test_failed_identification_closes_connection_and_releases_capacity(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    cancel: bool,
) -> None:
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=0,
    )

    async def identify(client):
        if cancel:
            raise asyncio.CancelledError

        raise ValueError("identification rejected")

    try:
        with pytest.raises(asyncio.CancelledError if cancel else ValueError):
            async with pool.lease_address("discovered:7001", identify=identify):
                pytest.fail("failed identification must not yield")

        assert not _FakeEnvelopeClient.created[0].is_connected
        async with pool.lease("peer-a"):
            pass
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
async def test_discovery_close_is_bounded_and_releases_reservation(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=0,
    )
    monkeypatch.setattr("tourillon.core.peer.pool.CLIENT_CLOSE_TIMEOUT", 0.01)
    close = _FakeEnvelopeClient.close

    async def blocked_close(client: _FakeEnvelopeClient) -> None:
        await close(client)
        if client.bind == "discovered:7001":
            await asyncio.Event().wait()

    monkeypatch.setattr(_FakeEnvelopeClient, "close", blocked_close)

    async def reject(client):
        raise ValueError("identification rejected")

    try:
        with pytest.raises(TimeoutError):
            async with (
                asyncio.timeout(1),
                pool.lease_address("discovered:7001", identify=reject),
            ):
                pytest.fail("failed identification must not yield")

        async with pool.lease("peer-a"):
            pass
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
async def test_discovery_reserves_capacity_before_connecting(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=0,
    )

    async def identify(client):
        with pytest.raises(TimeoutError, match="saturated"):
            await pool.acquire("peer-a")

        assert len(_FakeEnvelopeClient.created) == 1
        return "unlisted", client.bind

    try:
        async with pool.lease_address("discovered:7001", identify=identify):
            pass
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
async def test_shutdown_waits_for_discovery_and_prevents_adoption(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx, _as_topologymgr(_TopologyManagerStub()), fd_provider, telemetry
    )
    entered, finish = asyncio.Event(), asyncio.Event()

    async def identify(client):
        entered.set()
        await finish.wait()
        return "unlisted", client.bind

    async def discover():
        async with pool.lease_address("discovered:7001", identify=identify):
            pytest.fail("shut down pool must not yield")

    discovery = asyncio.create_task(discover())
    await entered.wait()
    shutdown = asyncio.create_task(pool.shutdown())
    asyncio.get_running_loop().call_soon(finish.set)

    try:
        with pytest.raises(RuntimeError, match="shut down"):
            await discovery

        await shutdown
        assert not _FakeEnvelopeClient.created[0].is_connected
    finally:
        finish.set()
        await asyncio.gather(discovery, shutdown, return_exceptions=True)


@pytest.mark.tourillon
async def test_address_discovery_refreshes_existing_topology_connection(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    topology = _TopologyManagerStub()
    pool = PeerPool(tls_ctx, _as_topologymgr(topology), fd_provider, telemetry)

    async def identify(client):
        topology.binds["peer-a"] = "canonical:7001"
        return "peer-a", "ignored:7001"

    try:
        async with (
            pool.lease("peer-a") as old,
            pool.lease_address("discovered:7001", identify=identify) as new,
        ):
            assert new is not old
            assert new.bind == "canonical:7001"
            assert old.is_connected

        assert not old.is_connected
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
@pytest.mark.parametrize("invalid", [("", "peer:7001"), ("peer", "invalid")])
async def test_invalid_discovered_identity_releases_reservation(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    invalid: tuple[str, str],
) -> None:
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=0,
    )

    async def identify(client):
        return invalid

    try:
        with pytest.raises(ValueError):
            async with pool.lease_address("discovered:7001", identify=identify):
                pytest.fail("invalid identity must not yield")

        async with pool.lease("peer-a"):
            pass
    finally:
        await pool.shutdown()


@pytest.mark.tourillon
def test_envelope_client_pool_requires_positive_max_size(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    topologymgr = _TopologyManagerStub()
    with pytest.raises(ValueError, match="max_size must be >= 1"):
        PeerPool(
            tls_ctx=tls_ctx,
            topologymgr=_as_topologymgr(topologymgr),
            fd_provider=fd_provider,
            max_size=0,
            telemetry=telemetry,
        )

    with pytest.raises(ValueError, match="idle_ttl must be > 0"):
        PeerPool(
            tls_ctx=tls_ctx,
            topologymgr=_as_topologymgr(topologymgr),
            fd_provider=fd_provider,
            idle_ttl=0,
            telemetry=telemetry,
        )


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_fails_for_unknown_peer(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    topologymgr = _TopologyManagerStub()
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(topologymgr),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    with pytest.raises(RuntimeError, match="unknown peer"):
        await pool.acquire("peer-z")


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_creates_and_reuses_client(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    first = await _acquire_fake_client(pool, "peer-a")
    second = await _acquire_fake_client(pool, "peer-a")

    assert first is second
    assert _connect_calls(first) == 1


@pytest.mark.tourillon
async def test_connecting_peer_does_not_block_other_peers_or_leases(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, finish = asyncio.Event(), asyncio.Event()
    original = _FakeEnvelopeClient.connect

    async def connect(client: _FakeEnvelopeClient) -> None:
        if client.bind.endswith(":4000"):
            entered.set()
            await finish.wait()
        await original(client)

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=2,
        max_overflow=0,
    )
    first = asyncio.create_task(pool.acquire("peer-a"))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        second = await asyncio.wait_for(pool.acquire("peer-b"), 1)
        await asyncio.wait_for(pool.release("peer-b", second), 1)
        same_started = asyncio.Event()

        async def acquire_same():
            same_started.set()
            return await pool.acquire("peer-a")

        same = asyncio.create_task(acquire_same())
        await asyncio.wait_for(same_started.wait(), 1)
        assert not same.done()

        finish.set()
        first_client, same_client = await asyncio.wait_for(
            asyncio.gather(first, same), 1
        )
        assert first_client is same_client
        assert (
            len(
                [
                    item
                    for item in _FakeEnvelopeClient.created
                    if item.bind.endswith(":4000")
                ]
            )
            == 1
        )
        await pool.release("peer-a", first_client)
        await pool.release("peer-a", same_client)
    finally:
        finish.set()
        await pool.shutdown()


@pytest.mark.tourillon
async def test_connect_reservation_is_released_when_cancelled(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    original = _FakeEnvelopeClient.connect

    async def connect(client: _FakeEnvelopeClient) -> None:
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(_TopologyManagerStub()),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=0,
        priority_size=0,
    )
    task = asyncio.create_task(pool.acquire("peer-a"))
    await asyncio.wait_for(entered.wait(), 1)
    with pytest.raises(TimeoutError, match="pool is saturated"):
        await pool.acquire("peer-b")

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pool._connecting == {}
    assert _FakeEnvelopeClient.created[0].close_calls == 1
    monkeypatch.setattr(_FakeEnvelopeClient, "connect", original)
    client = await asyncio.wait_for(pool.acquire("peer-b"), 1)
    await pool.release("peer-b", client)
    await pool.shutdown()


@pytest.mark.tourillon
async def test_shutdown_waits_for_inflight_connection_and_closes_it(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, finish = asyncio.Event(), asyncio.Event()
    original = _FakeEnvelopeClient.connect

    async def connect(client: _FakeEnvelopeClient) -> None:
        entered.set()
        await finish.wait()
        await original(client)

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    pool = PeerPool(
        tls_ctx, _as_topologymgr(_TopologyManagerStub()), fd_provider, telemetry
    )
    task = asyncio.create_task(pool.acquire("peer-a"))
    await asyncio.wait_for(entered.wait(), 1)
    shutdown_started = asyncio.Event()

    async def close_pool() -> None:
        shutdown_started.set()
        await pool.shutdown()

    shutdown = asyncio.create_task(close_pool())
    await asyncio.wait_for(shutdown_started.wait(), 1)
    assert not shutdown.done()

    finish.set()
    with pytest.raises(RuntimeError, match="shut down"):
        await task
    await asyncio.wait_for(shutdown, 1)
    assert _FakeEnvelopeClient.created[0].close_calls == 1
    assert pool._connecting == {}


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_reuses_existing_client_without_reconnecting(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    client = await _acquire_fake_client(pool, "peer-a")
    client.is_connected = False

    same_client = await _acquire_fake_client(pool, "peer-a")

    assert same_client is client
    assert _connect_calls(client) == 1


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_recreates_client_when_bind_changes(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    topologymgr = _TopologyManagerStub()
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(topologymgr),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    old_client = await _acquire_fake_client(pool, "peer-a")
    topologymgr.binds["peer-a"] = "127.0.0.1:5000"
    new_client = await _acquire_fake_client(pool, "peer-a")

    assert new_client is not old_client
    assert _close_calls(old_client) == 0
    await pool.release("peer-a", old_client)
    assert _close_calls(old_client) == 1
    assert new_client.bind == "127.0.0.1:5000"


@pytest.mark.tourillon
async def test_refresh_does_not_block_other_peers_or_old_lease_release(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topology = _TopologyManagerStub()
    pool = PeerPool(
        tls_ctx, _as_topologymgr(topology), fd_provider, telemetry, max_size=2
    )
    old = await _acquire_fake_client(pool, "peer-a")
    other = await _acquire_fake_client(pool, "peer-b")
    entered, finish = asyncio.Event(), asyncio.Event()
    original = _FakeEnvelopeClient.connect

    async def connect(client: _FakeEnvelopeClient) -> None:
        if client.bind.endswith(":7000"):
            entered.set()
            await finish.wait()
        await original(client)

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    topology.binds["peer-a"] = "127.0.0.1:7000"
    refresh = asyncio.create_task(pool.acquire("peer-a"))

    try:
        await asyncio.wait_for(entered.wait(), 1)
        await asyncio.wait_for(pool.release("peer-a", old), 1)
        await asyncio.wait_for(pool.release("peer-b", other), 1)
        reused = await asyncio.wait_for(pool.acquire("peer-b"), 1)
        await pool.release("peer-b", reused)
        assert old.close_calls == 0

        finish.set()
        new = await asyncio.wait_for(refresh, 1)
        assert new.bind == "127.0.0.1:7000"
        assert old.close_calls == 1
        await pool.release("peer-a", new)
    finally:
        finish.set()
        await asyncio.gather(refresh, return_exceptions=True)
        await pool.shutdown()


@pytest.mark.tourillon
async def test_failed_refresh_releases_pin_and_preserves_old_connection(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topology = _TopologyManagerStub()
    pool = PeerPool(
        tls_ctx, _as_topologymgr(topology), fd_provider, telemetry, max_size=1
    )
    old = await _acquire_fake_client(pool, "peer-a")
    original = _FakeEnvelopeClient.connect

    async def connect(client: _FakeEnvelopeClient) -> None:
        if client.bind.endswith(":7000"):
            raise OSError("connection failed")
        await original(client)

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    topology.binds["peer-a"] = "127.0.0.1:7000"

    with pytest.raises(OSError, match="connection failed"):
        await pool.acquire("peer-a")

    assert _FakeEnvelopeClient.created[-1].close_calls == 1
    assert old.close_calls == 0
    topology.binds["peer-a"] = old.bind
    same = await pool.acquire("peer-a")
    assert same is old
    await pool.release("peer-a", old)
    await pool.release("peer-a", same)
    await pool.shutdown()


@pytest.mark.tourillon
async def test_cancelled_refresh_releases_unleased_overflow(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topology = _TopologyManagerStub()
    pool = PeerPool(
        tls_ctx,
        _as_topologymgr(topology),
        fd_provider,
        telemetry,
        max_size=1,
        max_overflow=1,
    )
    permanent = await pool.acquire("peer-a")
    old = await pool.acquire("peer-b")
    entered = asyncio.Event()

    async def connect(client: _FakeEnvelopeClient) -> None:
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(_FakeEnvelopeClient, "connect", connect)
    topology.binds["peer-b"] = "127.0.0.1:7000"
    refresh = asyncio.create_task(pool.acquire("peer-b"))
    await asyncio.wait_for(entered.wait(), 1)
    await pool.release("peer-b", old)
    refresh.cancel()

    with pytest.raises(asyncio.CancelledError):
        await refresh

    assert old.close_calls == 1
    assert _FakeEnvelopeClient.created[-1].close_calls == 1
    assert "peer-b" not in pool._overflows
    await pool.release("peer-a", permanent)
    await pool.shutdown()


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_evicts_lru_when_max_size_is_reached(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        max_size=1,
        max_overflow=0,
        telemetry=telemetry,
    )

    old_client = await _acquire_fake_client(pool, "peer-a")
    await pool.release("peer-a", old_client)
    new_client = await _acquire_fake_client(pool, "peer-b")

    assert new_client.bind == "127.0.0.1:5000"
    assert _close_calls(old_client) == 1

    await pool.release("peer-b", new_client)
    again = await pool.acquire("peer-a")
    assert again.bind == "127.0.0.1:4000"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_uses_ephemeral_client_when_pool_is_full_and_all_clients_are_busy(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        max_size=1,
        max_overflow=1,
        telemetry=telemetry,
    )
    pooled_client = await _acquire_fake_client(pool, "peer-a")

    fallback_client = await _acquire_fake_client(pool, "peer-b")

    assert fallback_client is not pooled_client
    assert "peer-b" in pool._overflows
    assert _connect_calls(fallback_client) == 1


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_fails_when_pool_is_full_and_busy_without_fallback(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        max_size=1,
        max_overflow=0,
        telemetry=telemetry,
    )
    await pool.acquire("peer-a")
    old_client = await _acquire_fake_client(pool, "peer-a")

    with pytest.raises(TimeoutError, match="pool is saturated"):
        await _acquire_fake_client(pool, "peer-b")

    assert _close_calls(old_client) == 0


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_refreshes_expired_idle_client(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        min_size=0,
        idle_ttl=0.01,
        telemetry=telemetry,
    )

    old_client = await _acquire_fake_client(pool, "peer-a")
    await pool.release("peer-a", old_client)
    await asyncio.sleep(0.02)
    await pool._remove_expired()
    new_client = await _acquire_fake_client(pool, "peer-a")

    assert new_client is not old_client
    assert _close_calls(old_client) == 1


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_applies_connection_timeout(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        connection_timeout=0.01,
        telemetry=telemetry,
    )

    def delayed_client(
        bind: str,
        tls_ctx: ssl.SSLContext,
        fd: object | None = None,
        logger: object | None = None,
        *,
        context: Callable[[], bytes] | None = None,
    ) -> _FakeEnvelopeClient:
        client = _FakeEnvelopeClient(
            bind=bind, tls_ctx=tls_ctx, fd=fd, logger=logger, context=context
        )
        client.connect_delay = 0.1
        return client

    monkeypatch.setattr("tourillon.core.peer.pool.PeerClient", delayed_client)

    with pytest.raises(asyncio.TimeoutError):
        await pool.acquire("peer-a")


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_release_and_close_all_close_clients(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        max_size=1,
        max_overflow=1,
        telemetry=telemetry,
    )

    first = await _acquire_fake_client(pool, "peer-a")
    second = await _acquire_fake_client(pool, "peer-b")

    # overflow is closed on release when no user keeps a reference.
    await pool.release("peer-a", first)
    await pool.release("peer-b", second)
    assert _close_calls(first) == 0
    assert _close_calls(second) == 1

    await pool.shutdown()
    assert _close_calls(first) == 1
    assert pool._permanents == {}
    assert pool._overflows == {}


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_lease_acquires_and_releases_client(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    async with pool.lease("peer-a") as client:
        assert isinstance(client, _FakeEnvelopeClient)
        assert pool._permanents["peer-a"].refcount == 1

    assert pool._permanents["peer-a"].refcount == 0


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_lease_releases_even_when_context_raises(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
    fd_provider: FailureDetectorProvider,
) -> None:
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=fd_provider,
        telemetry=telemetry,
    )

    with pytest.raises(RuntimeError, match="boom"):
        async with pool.lease("peer-a"):
            raise RuntimeError("boom")

    assert pool._permanents["peer-a"].refcount == 0


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_acquire_uses_single_detector_instance_per_peer(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
) -> None:
    provider = _FakeDetectorProvider()
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=cast(FailureDetectorProvider, cast(object, provider)),
        telemetry=telemetry,
    )

    client = await _acquire_fake_client(pool, "peer-a")
    detector = pool.failure_detector("peer-a")

    assert len(provider.created) == 1
    assert detector is provider.created[0]
    assert client.fd is detector


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_release_stops_detector_when_overflow_peer_is_removed(
    tls_ctx: ssl.SSLContext,
    telemetry: Telemetry,
) -> None:
    provider = _FakeDetectorProvider()
    pool = PeerPool(
        tls_ctx=tls_ctx,
        topologymgr=_as_topologymgr(_TopologyManagerStub()),
        fd_provider=cast(FailureDetectorProvider, cast(object, provider)),
        max_size=1,
        max_overflow=1,
        telemetry=telemetry,
    )

    await _acquire_fake_client(pool, "peer-a")
    overflow_client = await _acquire_fake_client(pool, "peer-b")
    overflow_fd = pool.failure_detector("peer-b")
    assert overflow_fd is not None

    await pool.release("peer-b", overflow_client)

    assert isinstance(overflow_fd, _FakeDetector)
    assert overflow_fd.stop_calls == 1
