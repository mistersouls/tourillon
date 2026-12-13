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
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from tourillon.core.ae.goal import Goal, GoalKind
from tourillon.core.ae.obligations import ObligationQueue
from tourillon.core.ae.reconciler import AeReconciler, Unit
from tourillon.core.config import StorageConfig
from tourillon.core.exceptions import AntiEntropyRejectError
from tourillon.core.gossip.topology import TopologyManager
from tourillon.core.models.ae import (
    BucketsRequest,
    FetchRequest,
    FetchResponse,
    KeysRequest,
    PushRequest,
    PushResponse,
    RangeRequest,
    RootsRequest,
    Scope,
)
from tourillon.core.models.config import AeConfig
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.storageschema import (
    Key,
    Keyspace,
    KVPair,
    Obligation,
    Pid,
    Record,
    Tag,
    TagKind,
    Value,
)
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.services.ae import AeService
from tourillon.core.spaces.hashspace import HashSpace
from tourillon.core.storage.local import LocalStore
from tourillon.core.telemetry import build_noop_telemetry
from tourillon.infra.storage.lmdb_storage import LmdbStorageProvider
from tourlib.adapter import MsgPackSerializer
from tourlib.envelope import replay_envelope
from tourlib.models.ae import RunRequest
from tourlib.models.node import NodeInfo
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon

_REQUESTS = {
    "ae.roots": RootsRequest,
    "ae.buckets": BucketsRequest,
    "ae.range": RangeRequest,
    "ae.keys": KeysRequest,
    "ae.fetch": FetchRequest,
    "ae.push": PushRequest,
}


class _Peer:
    def __init__(self, service: AeService) -> None:
        self.service = service
        self.serializer = MsgPackSerializer()

    async def request(self, request):
        body = self.serializer.decode(request.payload)
        if request.kind == "node.info":
            node_id = self.service._tracker.view.node_id
            response = NodeInfo(node_id, f"{node_id}:9000", "READY", 1)
            return replay_envelope(
                kind="node.info.accept",
                request=request,
                payload=self.serializer.encode(response.to_dict()),
            )

        try:
            model = _REQUESTS[request.kind].from_dict(body)
            response = await getattr(self.service, request.kind.split(".")[1])(model)
            kind = f"{request.kind}.accept"
        except AntiEntropyRejectError as exc:
            response = exc
            kind = f"{request.kind}.reject"
        return replay_envelope(
            kind=kind,
            request=request,
            payload=self.serializer.encode(response.to_dict()),
        )


class _Pool:
    def __init__(self) -> None:
        self.peers: dict[str, _Peer] = {}
        self.lease_calls = 0
        self.address_calls = 0

    def failure_detector(self, peer: str):
        return None

    @asynccontextmanager
    async def lease(self, peer: str):
        self.lease_calls += 1
        yield self.peers[peer]

    @asynccontextmanager
    async def lease_address(self, address: str, *, identify):
        self.address_calls += 1
        peer = self.peers[address.split(":")[0]]
        node_id, _ = await identify(peer)
        assert node_id == address.split(":")[0]
        yield peer


def _record(key: bytes, wall_ms: int) -> Record:
    partitioner = Partitioner(hashspace=HashSpace(bits=8), pshift=4, gshift=1)
    for suffix in range(1000):
        address = Address(namespace=b"ns", key=key + str(suffix).encode())
        if partitioner.pid_for_hash(partitioner.space.hash(address.to_bytes())) == 1:
            break
    else:
        raise AssertionError("no address found in partition 1")

    return Record(
        key=Key(
            pid=Pid(1),
            address=address,
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
        ),
        tag=Tag(kind=TagKind.LIVE),
        value=Value(data=key, quorum_write=1),
    )


@pytest.fixture
async def topology():
    topology = TopologyManager()
    for node, token in (("node-a", "0x0"), ("node-b", "0x80")):
        await topology.apply_member(
            Member(
                node_id=node,
                peer_address=f"{node}:9000",
                epoch=1,
                phase=MemberPhase.READY,
                tokens=(token,),
            )
        )
    return topology


@pytest.fixture
async def peers(tmp_path: Path, topology: TopologyManager):
    partitioner = Partitioner(hashspace=HashSpace(bits=8), pshift=4, gshift=1)
    pool = _Pool()
    stores = []
    reconcilers = {}
    for node in ("node-a", "node-b"):
        storage = LmdbStorageProvider().create(
            StorageConfig(data_dir=str(tmp_path / node), group_size="8Mi")
        )
        stores.append(storage)
        local = LocalStore(storage, partitioner, build_noop_telemetry(), bucket_shift=4)
        reconciler = AeReconciler(
            node_id=node,
            config=AeConfig(grace=0, min_interval=0, sweep_period=0),
            replication_factor=2,
            local_store=local,
            partitioner=partitioner,
            topologymgr=topology,
            peer_pool=pool,  # type: ignore[arg-type]
            serializer=MsgPackSerializer(),
            telemetry=build_noop_telemetry(),
        )
        service = AeService(local, reconciler.tracker, reconciler.gate, concurrency=4)
        pool.peers[node] = _Peer(service)
        reconcilers[node] = (local, reconciler, service, storage)
        await reconciler.tracker.start()
        reconciler.gate.set()
    try:
        for _, reconciler, _, _ in reconcilers.values():
            await asyncio.wait_for(reconciler.tracker.wait_ready(), 2)
        yield reconcilers
    finally:
        for _, reconciler, _, _ in reconcilers.values():
            await reconciler.tracker.stop()
        for storage in stores:
            await storage.close()


async def test_reconciler_exchanges_missing_versions_in_both_directions(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    first, second = _record(b"left", 16), _record(b"right", 32)
    await left.put(first)
    await right.put(second)

    view = await reconciler.tracker.wait_ready()
    await reconciler.run_unit(Unit("node-b", (1,)), view, asyncio.Event())

    assert await left.read_records([first.key, second.key], 10000) == (
        [first, second],
        2,
    )
    assert await right.read_records([first.key, second.key], 10000) == (
        [first, second],
        2,
    )
    assert (await left.roots([1])) == (await right.roots([1]))


@pytest.mark.parametrize("bucket", [None, 1])
async def test_manual_run_targets_explicit_peer_and_scope(peers, bucket) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    first, second, outside = (
        _record(b"left", 16),
        _record(b"right", 17),
        _record(b"outside", 32),
    )
    await left.put(first)
    await right.put(second)
    await right.put(outside)
    pool = reconciler._pool

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1, bucket))

    assert report.result == "completed" and report.error is None
    assert (report.initiator, report.peer) == ("node-a", "node-b")
    assert (report.before, report.after) == ("different", "match")
    assert report.pulled == (2 if bucket is None else 1)
    assert report.pushed == 1
    assert report.pulled_bytes > 0 and report.pushed_bytes == first.size()
    assert report.scanned > 0 and report.elapsed_seconds >= 0
    assert pool.address_calls == 1 and pool.lease_calls == 0
    records, _ = await left.read_records([first.key, second.key, outside.key], 10000)
    assert records == ([first, second, outside] if bucket is None else [first, second])

    repeat = await reconciler.run_manual(RunRequest("node-b:9000", 1, bucket))
    assert (repeat.before, repeat.after, repeat.result) == (
        "match",
        "match",
        "completed",
    )
    assert repeat.pulled == repeat.pushed == repeat.scanned == 0


async def test_manual_run_rejects_same_node_and_non_replica(peers) -> None:
    _, reconciler, _, _ = peers["node-a"]
    same = await reconciler.run_manual(RunRequest("node-a:9000", 1))
    assert same.result == "failed" and "distinct" in same.error

    view = reconciler.tracker.view
    from dataclasses import replace

    reconciler.tracker._view = replace(
        view, replicas=(("node-a",),) * len(view.replicas)
    )
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))
    assert report.result == "failed"
    assert "expected replicas: node-a (node-a:9000)" in report.error
    assert report.pulled == report.pushed == 0


async def test_manual_run_refuses_unknown_partition_and_closed_admission(peers) -> None:
    _, reconciler, _, _ = peers["node-a"]
    report = await reconciler.run_manual(RunRequest("node-b:9000", 16))
    assert report.result == "failed" and "unknown partition" in report.error
    assert reconciler._pool.address_calls == 0
    reconciler.gate.clear()
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))
    assert report.result == "failed" and "not serving" in report.error


async def test_manual_run_rejects_bucket_outside_timestamp_range(peers) -> None:
    _, reconciler, _, _ = peers["node-a"]

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1, (1 << 64) - 1))

    assert report.result == "failed" and "timestamp range" in report.error
    assert reconciler._pool.address_calls == 0


async def test_manual_run_does_not_repair_versions_beyond_cutoff(peers) -> None:
    import time

    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    future = _record(b"future", time.time_ns() // 1_000_000 + 10000)
    await right.put(future)

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "incomplete"
    assert report.after == "different" and report.error
    assert report.pulled == 0
    assert (await left.read_records([future.key], 10000))[0] == []


async def test_manual_run_preserves_confirmed_counts_when_budget_is_spent(
    peers,
) -> None:
    from dataclasses import replace

    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    await left.put(_record(b"outgoing", 16))
    await right.put(_record(b"incoming", 17))
    runner = reconciler._manual
    runner._config = replace(runner._config, max_repairs_per_cycle=1)

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "incomplete" and "repairs" in report.error
    assert report.pulled + report.pushed == 1


async def test_manual_run_checks_peer_retention_before_transfer(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    right._retention_versions = 3
    await left.put(_record(b"outgoing", 16))

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "failed" and "retention" in report.error
    assert report.pulled == report.pushed == 0


async def test_manual_run_reports_lost_ack_without_claiming_remote_application(
    peers, monkeypatch: pytest.MonkeyPatch
) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    record = _record(b"outgoing", 16)
    await left.put(record)
    peer = reconciler._pool.peers["node-b"]
    request = peer.request

    async def lose_ack(envelope):
        response = await request(envelope)
        if envelope.kind == "ae.push":
            raise ConnectionError("push acknowledgement lost")

        return response

    monkeypatch.setattr(peer, "request", lose_ack)
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "incomplete" and "acknowledgement lost" in report.error
    assert report.pushed == report.pushed_bytes == 0
    assert (await right.read_records([record.key], 10000))[0] == [record]


async def test_manual_run_view_mismatch_fails_before_transfers(
    peers,
) -> None:
    from dataclasses import replace

    left, reconciler, _, _ = peers["node-a"]
    _, remote, _, _ = peers["node-b"]
    view = remote.tracker.view
    remote.tracker._view = replace(view, replicas=(("node-b",),) * len(view.replicas))
    await left.put(_record(b"outgoing", 16))

    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "failed" and "replica views differ" in report.error
    assert report.pulled == report.pushed == 0


@pytest.mark.parametrize("invalid", ["mode", "payload"])
async def test_manual_run_rejects_invalid_peer_response(
    peers,
    monkeypatch: pytest.MonkeyPatch,
    invalid: str,
) -> None:
    from dataclasses import replace

    _, reconciler, _, _ = peers["node-a"]
    peer = reconciler._pool.peers["node-b"]
    original = peer.request

    async def malformed(request):
        response = await original(request)
        if request.kind == "ae.roots":
            if invalid == "mode":
                return replace(response, mode=1)

            return replace(response, payload=peer.serializer.encode([]))

        return response

    monkeypatch.setattr(peer, "request", malformed)
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))

    assert report.result == "failed" and invalid in report.error
    assert report.pulled == report.pushed == 0


async def test_manual_run_concurrency_is_bounded_and_cancellation_releases_slot(
    peers,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    _, reconciler, _, _ = peers["node-a"]
    runner = reconciler._manual
    runner._config = replace(runner._config, concurrency=1)
    entered, finish = asyncio.Event(), asyncio.Event()
    peer = reconciler._pool.peers["node-b"]
    original = peer.request

    async def blocked(request):
        if request.kind == "node.info":
            entered.set()
            await finish.wait()

        return await original(request)

    monkeypatch.setattr(peer, "request", blocked)
    request = RunRequest("node-b:9000", 1)
    task = asyncio.create_task(reconciler.run_manual(request))
    await entered.wait()

    try:
        report = await reconciler.run_manual(request)
        assert report.result == "failed" and "capacity exceeded" in report.error
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        finish.set()
        assert (await reconciler.run_manual(request)).result == "completed"
    finally:
        finish.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_manual_run_timeout_is_reported_and_not_retried(
    peers, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, reconciler, _, _ = peers["node-a"]
    peer = reconciler._pool.peers["node-b"]
    monkeypatch.setattr("tourillon.core.ae.manual.AE_RUN_TIMEOUT", 0.01)

    async def unavailable(request):
        await asyncio.Event().wait()

    monkeypatch.setattr(peer, "request", unavailable)
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))
    assert report.result == "failed" and report.error
    assert reconciler._pool.address_calls == 1


async def test_manual_run_invalidated_view_cannot_report_completion(
    peers, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, reconciler, _, _ = peers["node-a"]
    peer = reconciler._pool.peers["node-b"]
    request = peer.request

    async def invalidate(envelope):
        response = await request(envelope)
        if envelope.kind == "ae.roots":
            reconciler.tracker.stale_signal().set()

        return response

    monkeypatch.setattr(peer, "request", invalidate)
    report = await reconciler.run_manual(RunRequest("node-b:9000", 1))
    assert report.result == "incomplete" and report.after == "unknown"
    assert report.error


@pytest.mark.parametrize(
    ("kind", "counted"),
    [
        ("sync_in", "incoming"),
        ("sync_out", "outgoing"),
        ("sweep", None),
        ("handoff", None),
    ],
)
async def test_goal_counts_only_transfers_serving_its_kind(
    peers, kind: GoalKind, counted: str | None
) -> None:
    local, reconciler, _, _ = peers["node-a"]
    remote, _, _, _ = peers["node-b"]
    records = {
        "incoming": _record(b"incoming", 32),
        "outgoing": _record(b"outgoing", 48),
    }
    await remote.put(records["incoming"])
    await local.put(records["outgoing"])
    view = await reconciler.tracker.wait_ready()
    goal = Goal(kind)
    sync = reconciler._session("node-b", view, asyncio.Event(), 10_000, goal)

    await sync.sync_pid(1)

    expected = 0 if counted is None else records[counted].size()
    keys = [record.key for record in records.values()]
    both = (list(records.values()), 2)

    assert goal.kind == kind
    assert goal.snapshot().bytes_transferred == expected
    assert await local.read_records(keys, 10000) == both
    assert await remote.read_records(keys, 10000) == both


async def test_reconciler_status_reports_exchanges_and_admission(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    first, second = _record(b"left", 16), _record(b"right", 32)
    await left.put(first)
    await right.put(second)

    view = await reconciler.tracker.wait_ready()
    await reconciler.run_unit(Unit("node-b", (1,)), view, asyncio.Event())
    status = reconciler.status()

    assert (status.delivery_running, status.sweep_running) == (False, False)
    assert (status.view_available, status.admission_open) == (True, True)
    assert (status.sessions, status.diverged) == (1, 1)
    assert (status.pulled_versions, status.pushed_versions) == (1, 1)
    assert status.pulled_bytes == second.size()
    assert status.pushed_bytes == first.size()
    assert (status.queued, status.in_flight) == (0, 0)
    assert status.last_failure is None


async def test_reconciler_status_reports_closed_admission_and_last_failure(
    peers,
) -> None:
    _, reconciler, _, _ = peers["node-a"]
    reconciler.gate.clear()
    await reconciler.tracker.stop()
    reconciler._stats.failed(RuntimeError("peer unreachable"))  # noqa: SLF001

    status = reconciler.status()

    assert (status.view_available, status.admission_open) == (False, False)
    assert status.last_failure is not None
    assert "peer unreachable" in status.last_failure.message


async def test_reconciler_converges_after_puts_beyond_retention(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    versions = [_record(b"key", wall_ms) for wall_ms in (16, 32, 48)]
    for record in versions:
        await left.put(record)

    view = await reconciler.tracker.wait_ready()
    await reconciler.run_unit(Unit("node-b", (1,)), view, asyncio.Event())

    keys = [record.key for record in versions]
    expected = (versions[1:], 3)
    assert await left.read_records(keys, 10000) == expected
    assert await right.read_records(keys, 10000) == expected
    assert (await left.roots([1])) == (await right.roots([1]))


async def test_tracker_invalidates_view_when_phase_changes(
    peers, topology: TopologyManager
) -> None:
    _, reconciler, _, _ = peers["node-a"]
    tracker = reconciler.tracker
    before = await tracker.wait_ready()
    stale = tracker.stale_signal()
    member = (await topology.snapshot()).registry.get("node-a")
    assert member is not None
    draining = Member(
        node_id=member.node_id,
        peer_address=member.peer_address,
        epoch=member.epoch + 1,
        phase=MemberPhase.DRAINING,
        tokens=member.tokens,
    )

    assert before.owns
    assert await topology.apply_member(draining)
    await asyncio.wait_for(stale.wait(), timeout=2)
    after = await asyncio.wait_for(tracker.wait_ready(), timeout=3)
    assert not after.owns
    assert before.serial == after.serial


async def test_sync_pid_accepts_cutoff_in_first_bucket(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    await left.put(_record(b"recent", 16))
    view = await reconciler.tracker.wait_ready()
    sync = reconciler._session(
        "node-b", view, asyncio.Event(), cutoff_ms=0, goal=Goal("sweep")
    )

    await sync.sync_pid(1)

    assert 1 in sync.recent


async def test_reconciler_preserves_data_when_remote_is_not_serving(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, remote, _, _ = peers["node-b"]
    record = _record(b"left", 16)
    await left.put(record)
    remote.gate.clear()

    view = await reconciler.tracker.wait_ready()
    await reconciler.run_unit(Unit("node-b", (1,)), view, asyncio.Event())

    assert await left.read_records([record.key], 10000) == ([record], 1)
    assert await right.read_records([record.key], 10000) == ([], 1)


async def test_sync_in_waits_for_and_copies_source_versions(peers) -> None:
    source, _, _, _ = peers["node-a"]
    destination, reconciler, _, _ = peers["node-b"]
    record = _record(b"source", 16)
    await source.put(record)

    goal = Goal("sync_in")
    await asyncio.wait_for(reconciler.sync(goal), timeout=3)

    assert goal.snapshot().bytes_transferred == record.size()
    assert await destination.read_records([record.key], 10000) == ([record], 1)


@pytest.mark.parametrize("kind", ["sweep", "handoff"])
async def test_sync_rejects_goals_the_reconciler_schedules_itself(
    peers, kind: GoalKind
) -> None:
    _, reconciler, _, _ = peers["node-b"]
    goal = Goal(kind)

    with pytest.raises(ValueError, match=f"ae.sync cannot serve a {kind} goal"):
        await asyncio.wait_for(reconciler.sync(goal), timeout=1)

    assert goal.snapshot().bytes_transferred == 0


@pytest.mark.parametrize("serving", [True, False])
async def test_obligations_are_removed_only_after_peer_accepts(
    peers, serving: bool
) -> None:
    left, reconciler, _, storage = peers["node-a"]
    right, remote, _, _ = peers["node-b"]
    record = _record(b"debt", 16)
    obligation = Obligation("node-b", record.key)
    await left.put(record)
    transactional = await storage.transactional_for(0)
    async with transactional.transaction(write=True) as txn:
        await txn.put(KVPair(obligation.to_bytes(), b"", Keyspace.META)).get()
    if not serving:
        remote.gate.clear()

    view = await reconciler.tracker.wait_ready()
    await reconciler.deliver([obligation], view)

    expected = [] if serving else [obligation]
    assert await left.list_obligations() == expected
    expected_records = [record] if serving else []
    assert await right.read_records([record.key], 10000) == (expected_records, 1)


async def test_read_repair_obligation_survives_reload_and_delivers(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    record = _record(b"read-repair", 16)
    obligation = Obligation("node-b", record.key)
    await left.hint(record, [obligation.target])

    await reconciler._reload()
    batch = reconciler.queue.take(1)
    assert batch == [obligation]
    try:
        await reconciler.deliver(batch, await reconciler.tracker.wait_ready())
    finally:
        reconciler.queue.settle(len(batch))
    assert await right.read_records([record.key], 10000) == ([record], 1)
    assert await left.list_obligations() == []


async def test_queue_overflow_reloads_committed_read_repairs(peers) -> None:
    left, reconciler, _, _ = peers["node-a"]
    right, _, _, _ = peers["node-b"]
    records = [_record(b"first", 16), _record(b"second", 32)]
    obligations = [Obligation("node-b", record.key) for record in records]
    reconciler._obligations = ObligationQueue(capacity=1)
    for record, obligation in zip(records, obligations, strict=True):
        await left.hint(record, [obligation.target])
        reconciler.queue.submit([obligation])
    assert reconciler.queue.backlog
    view = await reconciler.tracker.wait_ready()
    for _ in range(2):
        batch = reconciler.queue.take(1)
        try:
            await reconciler.deliver(batch, view)
        finally:
            reconciler.queue.settle(len(batch))
        await reconciler._reload()
    assert await left.list_obligations() == []
    assert await right.read_records([record.key for record in records], 10000) == (
        records,
        2,
    )


async def test_sweep_stops_on_stale_view_and_completes_for_live_view(peers) -> None:
    _, reconciler, _, _ = peers["node-a"]
    view = await reconciler.tracker.wait_ready()
    stale = asyncio.Event()
    stale.set()
    assert not await reconciler.sweep(view, stale)
    assert await reconciler.sweep(view, asyncio.Event())


async def test_push_counts_versions_ignored_by_retention(peers) -> None:
    right, _, service, _ = peers["node-b"]
    _, reconciler, _, _ = peers["node-a"]
    old, mid, new = _record(b"k", 16), _record(b"k", 32), _record(b"k", 48)
    assert await right.apply([mid, new]) == ["applied", "applied"]
    view = await reconciler.tracker.wait_ready()
    scope = Scope((1,), view.hash((1,)), right.retention_versions)

    response = await service.push(PushRequest(scope, (old, new)))

    assert response == PushResponse(applied=0, already_present=1, ignored_retention=1)
    assert response.delivery_count() == 2


@pytest.mark.parametrize("kind", [TagKind.HINT, TagKind.STAGING])
async def test_push_rejects_non_owned_record_without_pruning(peers, kind) -> None:
    right, _, service, _ = peers["node-b"]
    _, reconciler, _, _ = peers["node-a"]
    old, new = _record(b"k", 16), _record(b"k", 32)
    await right.put(old)
    invalid = Record(new.key, Tag(kind), new.value)
    view = await reconciler.tracker.wait_ready()
    scope = Scope((1,), view.hash((1,)), right.retention_versions)

    with pytest.raises(AntiEntropyRejectError) as caught:
        await service.push(PushRequest(scope, (new, invalid)))

    assert caught.value.code == AntiEntropyRejectError.INVALID
    assert await right.read_records([old.key, new.key], 10000) == ([old], 2)


async def test_push_rejects_foreign_record_without_applying_batch(peers) -> None:
    right, _, service, _ = peers["node-b"]
    _, reconciler, _, _ = peers["node-a"]
    valid = _record(b"k", 16)
    foreign = Record(
        Key(Pid(1), Address(b"foreign", b"key"), valid.key.ts),
        valid.tag,
        valid.value,
    )
    assert right.foreign(foreign)
    view = await reconciler.tracker.wait_ready()
    scope = Scope((1,), view.hash((1,)), right.retention_versions)

    with pytest.raises(AntiEntropyRejectError) as caught:
        await service.push(PushRequest(scope, (valid, foreign)))

    assert caught.value.code == AntiEntropyRejectError.INVALID
    assert await right.read_records([valid.key, foreign.key], 10000) == ([], 2)


async def test_pull_rejects_foreign_record_without_applying_it(peers) -> None:
    source, _, _, _ = peers["node-a"]
    destination, reconciler, _, _ = peers["node-b"]
    valid = _record(b"k", 16)
    foreign = Record(
        Key(Pid(1), Address(b"foreign", b"key"), valid.key.ts),
        valid.tag,
        valid.value,
    )
    assert destination.foreign(foreign)
    await source.put(foreign)
    view = await reconciler.tracker.wait_ready()
    goal = Goal("sync_in")
    sync = reconciler._session("node-a", view, asyncio.Event(), 0, goal)
    scope = Scope((1,), view.hash((1,)), destination.retention_versions)

    with pytest.raises(ValueError, match="wrong partition"):
        await sync._pull(scope, [foreign.key])

    assert await destination.read_records([foreign.key], 10000) == ([], 1)
    assert goal.snapshot().bytes_transferred == 0


@pytest.mark.parametrize("invalid", ["non_owned", "unrequested", "duplicate", "count"])
async def test_pull_rejects_malformed_fetch_response(
    peers, monkeypatch: pytest.MonkeyPatch, invalid: str
) -> None:
    destination, reconciler, _, _ = peers["node-b"]
    record = _record(b"k", 16)
    if invalid == "non_owned":
        records = (Record(record.key, Tag(TagKind.HINT), record.value),)
    elif invalid == "unrequested":
        records = (_record(b"other", 16),)
    elif invalid == "duplicate":
        records = (record, record)
    else:
        records = (record,)
    response = FetchResponse(records, consumed=2 if invalid == "count" else 1)
    peer = reconciler._pool.peers["node-a"]

    async def malformed(request):
        return replay_envelope(
            kind="ae.fetch.accept",
            request=request,
            payload=peer.serializer.encode(response.to_dict()),
        )

    monkeypatch.setattr(peer, "request", malformed)
    view = await reconciler.tracker.wait_ready()
    goal = Goal("sync_in")
    sync = reconciler._session("node-a", view, asyncio.Event(), 0, goal)
    scope = Scope((1,), view.hash((1,)), destination.retention_versions)

    with pytest.raises(ValueError):
        await sync._pull(scope, [record.key])

    assert await destination.read_records([record.key], 10000) == ([], 1)
    assert goal.snapshot().bytes_transferred == 0


async def test_push_rejects_mismatched_retention_policy(peers, caplog) -> None:
    right, _, service, _ = peers["node-b"]
    _, reconciler, _, _ = peers["node-a"]
    view = await reconciler.tracker.wait_ready()
    scope = Scope((1,), view.hash((1,)), right.retention_versions + 1)

    with pytest.raises(AntiEntropyRejectError) as caught:
        await service.push(PushRequest(scope, (_record(b"k", 16),)))

    assert caught.value.code == AntiEntropyRejectError.INVALID
    assert "retention mismatch" in caplog.text


async def test_push_with_matching_retention_logs_no_mismatch(peers, caplog) -> None:
    right, _, service, _ = peers["node-b"]
    _, reconciler, _, _ = peers["node-a"]
    view = await reconciler.tracker.wait_ready()
    scope = Scope((1,), view.hash((1,)), right.retention_versions)

    await service.push(PushRequest(scope, (_record(b"k", 16),)))

    assert "retention mismatch" not in caplog.text


def test_scope_round_trips_retention_versions() -> None:
    scope = Scope((1, 2), bytes(16), 3)
    assert Scope.from_dict(scope.to_dict()) == scope


def test_ae_keys_request_round_trips_without_owned_filter() -> None:
    scope = Scope((1,), bytes(16), 2)
    start = Key(Pid(1), Address(b"ns", b"a"), HLCTimestamp(1, 0, "node"))
    stop = Key(Pid(1), Address(b"ns", b"b"), HLCTimestamp(2, 0, "node"))
    request = KeysRequest(scope, start, stop, 10)
    document = request.to_dict()

    assert "owned_only" not in document
    assert KeysRequest.from_dict(document) == request


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"pids": (0,)}, "pids must be a list"),
        ({"pids": [True]}, "pids must be a non-empty list of integers >= 0"),
        (
            {"pids": [0], "retention_versions": 0},
            "retention_versions must be an integer >= 1",
        ),
        ({"pids": [0], "retention_versions": 65}, "retention_versions must be <= 64"),
    ],
)
def test_scope_reports_first_invalid_field_before_reading_view(
    document: dict[str, object], message: str
) -> None:
    with pytest.raises(ValueError) as exc:
        Scope.from_dict(document)

    assert type(exc.value) is ValueError
    assert str(exc.value) == message


@pytest.mark.parametrize("versions", [0, 65, True, None])
def test_scope_rejects_invalid_retention_versions(versions) -> None:
    document = {"pids": [1], "view": bytes(16), "retention_versions": versions}

    with pytest.raises(ValueError, match="retention_versions"):
        Scope.from_dict(document)
