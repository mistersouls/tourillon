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
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from time import perf_counter
from typing import Any, cast

import pytest

from tourillon.core.ae.obligations import ObligationQueue
from tourillon.core.exceptions import (
    InvalidQuorumError,
    InvalidRepairTokenError,
    NoReplicaAvailableError,
    QuorumNotMetError,
    StoreOperationError,
    VersionNotFoundError,
)
from tourillon.core.models.clock import HLCClock
from tourillon.core.models.member import Member, MemberPhase
from tourillon.core.models.repair import RepairIssue
from tourillon.core.models.replication import LookupRequest, WriteRequest
from tourillon.core.models.req import HintRequest
from tourillon.core.models.storageschema import (
    Key,
    Keyspace,
    KVPair,
    KVRef,
    Obligation,
    PartitionAddress,
    Pid,
    Record,
    Tag,
    TagKind,
    Value,
)
from tourillon.core.partition.placement import (
    PlacementStrategy,
    Preference,
    PreferenceList,
)
from tourillon.core.partition.types import LogicalPartition, PartitionPlacement
from tourillon.core.peer.caller import Caller
from tourillon.core.peer.pool import PeerPool
from tourillon.core.services.storage import StorageService
from tourillon.core.services.storage import StorageService as LegacyStorageService
from tourillon.core.spaces.vnode import VNode
from tourillon.core.storage.local import LocalStore
from tourlib.adapter import MsgPackSerializer
from tourlib.constant import MAX_CLOCK_SKEW_MS, MAX_QUORUM
from tourlib.envelope import Envelope, build_envelope
from tourlib.handle import DictPayload
from tourlib.models.kv import DeleteRequest, GetRequest, PutRequest, RepairRequest
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address, Meta, Version


class _PlacementStub:
    def __init__(
        self,
        preferences: tuple[Preference, ...],
        pid: int = 7,
        replication_factor: int = MAX_QUORUM,
    ) -> None:
        self._preferences = preferences
        self.replication_factor = replication_factor
        self._placement = PartitionPlacement(
            group=0,
            vnode=VNode(
                token=0, node_id=preferences[0].node_id if preferences else "node-a"
            ),
            partition=LogicalPartition(pid=pid, start=0, end=1),
        )

    async def preference_list(self, addr: Address) -> PreferenceList:
        return PreferenceList(placement=self._placement, preferences=self._preferences)

    async def placement_for(self, addr: Address) -> PartitionPlacement:
        return self._placement

    def pid_of(self, addr: Address) -> int:
        return self._placement.partition.pid


class _StoreStub:
    def __init__(self, record: Record | None = None) -> None:
        self.record = record
        self.get_calls: list[PartitionAddress] = []
        self.put_calls: list[Record] = []
        self.written: list[KVPair] = []
        self.obligations: list[Obligation] = []

    def on_put(self, kv: KVPair) -> None:
        """Hook for the session stub; subclasses raise here to fail a write."""
        self.written.append(kv)

    async def get(self, key: PartitionAddress) -> Record | None:
        self.get_calls.append(key)
        return self.record

    async def read_records(
        self, keys: list[Key], max_bytes: int
    ) -> tuple[list[Record], int]:
        assert max_bytes > 0
        records = [record for record in [self.record, *self.put_calls] if record]
        return [
            record for record in records if record.key in keys and record.tag.owned()
        ], len(keys)

    async def put(self, record: Record) -> bool:
        self.on_put(
            KVPair(
                record.key.to_bytes(Keyspace.LOGS),
                record.value.to_bytes(),
                Keyspace.LOGS,
            )
        )
        self.on_put(
            KVPair(
                record.key.to_bytes(Keyspace.TAGS),
                record.tag.to_bytes(),
                Keyspace.TAGS,
            )
        )
        self.put_calls.append(record)
        self.record = record
        return True

    async def hint(self, record: Record, targets: list[str]) -> list[Obligation]:
        if self.record is None or self.record.key.ts < record.key.ts:
            await self.put(record)
        obligations = [Obligation(target, record.key) for target in targets]
        self.obligations.extend(obligations)
        return obligations


class _SessionStub:
    def __init__(self, store: _StoreStub) -> None:
        self.store = store
        self._pairs: dict[tuple[Keyspace, bytes], KVPair] = {}
        if store.record is not None:
            self._pairs[(Keyspace.LOGS, store.record.key.to_bytes(Keyspace.LOGS))] = (
                KVPair(
                    key=store.record.key.to_bytes(Keyspace.LOGS),
                    value=store.record.value.to_bytes(),
                    keyspace=Keyspace.LOGS,
                )
            )
            self._pairs[(Keyspace.TAGS, store.record.key.to_bytes(Keyspace.TAGS))] = (
                KVPair(
                    key=store.record.key.to_bytes(Keyspace.TAGS),
                    value=store.record.tag.to_bytes(),
                    keyspace=Keyspace.TAGS,
                )
            )

    async def get(self, ref: KVRef) -> KVPair | None:
        return self._pairs.get((ref.keyspace, ref.key))

    async def put(self, kv: KVPair) -> None:
        self.store.on_put(kv)
        self._pairs[(kv.keyspace, kv.key)] = kv
        if kv.keyspace == Keyspace.LOGS:
            key = Key.from_bytes(kv.key, Keyspace.LOGS)
            value = Value.from_bytes(kv.value)
            self.store.record = Record(
                key=key,
                value=value,
                tag=(
                    self.store.record.tag
                    if self.store.record is not None
                    else Tag(kind=TagKind.LIVE)
                ),
            )
        if kv.keyspace == Keyspace.TAGS and self.store.record is not None:
            self.store.record = Record(
                key=self.store.record.key,
                value=self.store.record.value,
                tag=Tag.from_bytes(kv.value),
            )

    async def last(
        self,
        keyspace: Keyspace,
        prefix: Any | None = None,
        predicate: Any | None = None,
    ) -> KVPair | None:
        prefix_bytes = prefix.to_bytes() if prefix is not None else b""
        pairs = [
            pair
            for (ks, key), pair in self._pairs.items()
            if ks == keyspace and key.startswith(prefix_bytes)
        ]
        if predicate is not None:
            pairs = [pair for pair in pairs if predicate(pair)]
        if not pairs:
            return None
        return max(pairs, key=lambda pair: pair.key)


class _SessionProviderStub:
    def __init__(self, group_id: int, session: _SessionStub) -> None:
        self.group_id = group_id
        self._session = session

    @asynccontextmanager
    async def session(self, write: bool = False) -> Any:
        _ = write
        yield self._session

    async def close(self) -> None:
        return None


class _StorageStub:
    def __init__(self, store: _StoreStub) -> None:
        self.store = store
        self._session = _SessionStub(store)
        self.open_calls: list[int] = []

    async def session_provider_for(self, group: int) -> _SessionProviderStub:
        self.open_calls.append(group)
        return _SessionProviderStub(group, self._session)

    async def latest_hlc(self, total_groups: int) -> HLCTimestamp:
        _ = total_groups
        return HLCTimestamp(wall_ms=0, counter=0, node_id="node-a")

    async def close(self) -> None:
        return None


class _PartitionerStub:
    def __init__(self, pid: int = 7) -> None:
        self.space = _HashSpaceStub()
        self._pid = pid

    def group_for(self, pid: int) -> int:
        return pid

    def pid_for_hash(self, token: int) -> int:
        _ = token
        return self._pid


class _HashSpaceStub:
    def hash(self, data: bytes) -> int:
        _ = data
        return 0


class _RegistryStub:
    def __init__(self, members: dict[str, Member]) -> None:
        self._members = members

    def get(self, node_id: str) -> Member | None:
        return self._members.get(node_id)


class _TopologyStub:
    def __init__(self, members: dict[str, Member]) -> None:
        self.registry = _RegistryStub(members)


class _TopologyManagerStub:
    def __init__(self, members: dict[str, Member]) -> None:
        self._topology = _TopologyStub(members)

    async def snapshot(self) -> _TopologyStub:
        return self._topology


class _PeerClientStub:
    def __init__(
        self,
        serializer: MsgPackSerializer,
        responses: dict[str, Any | list[Any]],
        delays: dict[str, float | list[float]] | None = None,
    ) -> None:
        self._serializer = serializer
        self._responses = responses
        self._delays = {
            kind: (value.copy() if isinstance(value, list) else value)
            for kind, value in (delays or {}).items()
        }
        self.requests: list[Envelope] = []

    async def request(self, envelope: Envelope) -> Envelope:
        self.requests.append(envelope)
        delay = self._next_delay(envelope.kind)
        if delay:
            await asyncio.sleep(delay)
        if envelope.kind == "replication.hint" and envelope.kind not in self._responses:
            response = {"written": True}
        else:
            response = self._responses[envelope.kind]
        payload_doc = response.pop(0) if isinstance(response, list) else response
        if envelope.kind in {"replication.read", "replication.lookup"}:
            payload_doc = {"record": payload_doc}
        elif envelope.kind in {"replication.write", "replication.hint"}:
            payload_doc = {"written": True}
        payload = self._serializer.encode(payload_doc)
        return build_envelope(
            kind=f"{envelope.kind}.accept",
            payload=payload,
            schema_id=self._serializer.schema_id,
            correlation_id=envelope.correlation_id,
        )

    def _next_delay(self, kind: str) -> float:
        delay_value = self._delays.get(kind, 0.0)
        if isinstance(delay_value, list):
            delay_value = delay_value.pop(0)
        if isinstance(delay_value, (int, float)):
            return float(delay_value)
        return 0.0


class _PeerPoolStub:
    def __init__(self, client: _PeerClientStub, known_peers: set[str]) -> None:
        self._client = client
        self._known_peers = known_peers
        self.acquire_calls: list[str] = []
        self.release_calls: list[str] = []

    async def acquire(self, peer_id: str) -> _PeerClientStub:
        if peer_id not in self._known_peers:
            raise RuntimeError(f"unknown peer: {peer_id}")
        self.acquire_calls.append(peer_id)
        return self._client

    async def release(self, peer_id: str) -> None:
        self.release_calls.append(peer_id)

    @asynccontextmanager
    async def lease(self, peer_id: str):
        client = await self.acquire(peer_id)
        try:
            yield client
        finally:
            await self.release(peer_id)


def _member(node_id: str, bind: str) -> Member:
    return Member(
        node_id=node_id,
        peer_address=bind,
        epoch=1,
        phase=MemberPhase.READY,
        tokens=("01",),
    )


def _version(addr: Address, data: bytes = b"value", wall_ms: int = 3) -> Version:
    return Version(
        address=addr,
        data=data,
        meta=Meta(
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
            quorum_write=1,
        ),
    )


def _record(
    addr: Address,
    pid: int = 7,
    data: bytes = b"value",
    tombstone: bool = False,
    wall_ms: int = 3,
) -> Record:
    tag = Tag(kind=TagKind.TOMBSTONE if tombstone else TagKind.LIVE)
    return Record(
        key=Key(
            pid=Pid(pid),
            address=addr,
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
        ),
        value=Value(data=data, quorum_write=1),
        tag=tag,
    )


def _hint_record(
    addr: Address,
    target_node_id: str,
    *,
    pid: int = 7,
    data: bytes = b"value",
    tombstone: bool = False,
    wall_ms: int = 3,
    original_kind: TagKind = TagKind.LIVE,
) -> Record:
    original = Tag(kind=original_kind)
    return Record(
        key=Key(
            pid=Pid(pid),
            address=addr,
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
        ),
        value=Value(data=data, quorum_write=1),
        tag=Tag.hint(original, target_node_id),
    )


def _build_store(
    *,
    node_id: str,
    preferences: tuple[Preference, ...],
    members: dict[str, Member],
    local_store: _StoreStub,
    remote_responses: dict[str, Any],
    remote_delays: dict[str, Any] | None = None,
    response_delay: float = 0.05,
    partitioner_pid: int = 7,
    replication_factor: int = MAX_QUORUM,
) -> tuple[
    LegacyStorageService,
    _StorageStub,
    _PeerPoolStub,
    MsgPackSerializer,
    _PeerClientStub,
]:
    serializer = MsgPackSerializer()
    client = _PeerClientStub(serializer, remote_responses, remote_delays)
    peer_pool = _PeerPoolStub(client, known_peers=set(members))
    storage = _StorageStub(local_store)
    service = LegacyStorageService(
        node_id=node_id,
        store=cast(LocalStore, local_store),
        ae_queue=ObligationQueue(),
        placement=cast(
            PlacementStrategy,
            _PlacementStub(preferences, partitioner_pid, replication_factor),
        ),
        clock=HLCClock(node_id),
        caller=Caller(cast(PeerPool, peer_pool), serializer),
        response_delay=response_delay,
    )
    return service, storage, peer_pool, serializer, client


@pytest.mark.tourillon
def test_hint_request_roundtrip() -> None:
    req = HintRequest(
        target_node_id="node-b",
        record=_record(Address(namespace=b"ns", key=b"key"), data=b"value"),
    )

    rebuilt = HintRequest.from_dict(req.to_dict())

    assert rebuilt == req


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_exact_version_lookup_reads_owned_version() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    owned = _record(addr, data=b"value")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(owned),
        remote_responses={},
    )

    assert (await store.lookup(LookupRequest(owned.key))).record == owned


@pytest.mark.tourillon
@pytest.mark.parametrize("operation", ["get", "put", "delete"])
async def test_omitted_quorum_requires_a_replica(operation: str) -> None:
    store, *_ = _build_store(
        node_id="node-a",
        preferences=(),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )
    with pytest.raises(StoreOperationError):
        if operation == "get":
            await store.get(GetRequest(namespace=b"ns", key=b"key"))
        elif operation == "put":
            await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))
        else:
            await store.delete(DeleteRequest(namespace=b"ns", key=b"key"))


@pytest.mark.tourillon
async def test_omitted_quorums_record_one_and_allow_absent_reads() -> None:
    store, *_ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )
    assert await store.get(GetRequest(namespace=b"ns", key=b"key")) is None
    version = await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))
    assert version is not None
    assert version.meta.quorum_write == 1
    deleted = await store.delete(DeleteRequest(namespace=b"ns", key=b"key"))
    assert deleted is not None
    assert deleted.meta.quorum_write == 1
    await store.wait_complete()


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_elects_freshest_version_even_when_outnumbered() -> None:
    """Freshness decides: a plurality of replicas never outvotes a newer write.

    Two replicas still hold the older value and only one received the newer
    one, which is the normal state right after a write that reached a minority.
    Electing by plurality would silently discard that acknowledged write.
    """
    addr = Address(namespace=b"ns", key=b"key")
    stale = _record(addr, data=b"stale", wall_ms=3)
    fresh = _record(addr, data=b"fresh", wall_ms=9)
    store, storage, peer_pool, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-c": _member("node-c", "127.0.0.1:9002"),
        },
        local_store=_StoreStub(stale),
        remote_responses={"replication.read": [stale.to_dict(), fresh.to_dict()]},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version == _version(addr, data=b"fresh", wall_ms=9)
    assert storage.store.get_calls == [PartitionAddress(Pid(7), addr)]
    assert peer_pool.acquire_calls == ["node-b", "node-c"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_coordinates_locally_when_node_in_preference_list() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    expected_record = _record(addr, data=b"local", wall_ms=3)
    store, storage, peer_pool, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(expected_record),
        remote_responses={"replication.read": expected_record.to_dict()},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version == _version(addr, data=b"local")
    assert storage.store.get_calls == [PartitionAddress(Pid(7), addr)]
    assert peer_pool.acquire_calls == ["node-b"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_fans_out_to_all_available_preference_targets() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    remote = _record(addr, data=b"remote")
    store, storage, peer_pool, serializer, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-c": _member("node-c", "127.0.0.1:9002"),
        },
        local_store=_StoreStub(),
        remote_responses={"replication.read": [remote.to_dict(), remote.to_dict()]},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version == _version(addr, data=b"remote")
    assert storage.open_calls == []
    assert peer_pool.acquire_calls == ["node-b", "node-c"]
    assert peer_pool.release_calls == ["node-b", "node-c"]
    assert [request.kind for request in client.requests] == [
        "replication.read",
        "replication.read",
    ]
    payload = serializer.decode(client.requests[1].payload)
    assert payload["address"]["address"] == {"namespace": b"ns", "key": b"key"}


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_coordinates_and_uses_handoff_target() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    local = _record(addr, data=b"local")
    remote = _record(addr, data=b"remote")
    hinted = _hint_record(addr, "node-c", data=b"hinted")
    store, storage, peer_pool, serializer, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=False, handoff="node-d"),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-d": _member("node-d", "127.0.0.1:9003"),
        },
        local_store=_StoreStub(local),
        remote_responses={"replication.write": [remote.to_dict(), hinted.to_dict()]},
    )

    version = await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    assert version is not None
    assert version.address == addr
    assert version.data == b"value"
    assert version.meta.quorum_write == 1
    assert len(storage.store.put_calls) == 1
    assert [request.kind for request in client.requests] == [
        "replication.write",
        "replication.hint",
    ]
    second_payload = serializer.decode(client.requests[1].payload)
    assert second_payload["target"] == "node-c"
    assert second_payload["record"]["tag"]["kind"] == "LIVE"
    assert peer_pool.acquire_calls == ["node-b", "node-d"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_replicates_to_handoff_and_readable_targets() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    hinted = _hint_record(addr, "node-b", data=b"hinted")
    store, storage, peer_pool, _, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=True, handoff="node-z"),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={
            "node-z": _member("node-z", "127.0.0.1:9009"),
            "node-c": _member("node-c", "127.0.0.1:9002"),
        },
        local_store=_StoreStub(),
        remote_responses={"replication.write": [hinted.to_dict(), hinted.to_dict()]},
    )

    version = await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    assert version.address == addr
    assert version.data == b"value"
    assert storage.open_calls == []
    assert peer_pool.acquire_calls == ["node-z", "node-c"]
    assert [request.kind for request in client.requests] == [
        "replication.hint",
        "replication.write",
    ]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_delete_returns_unique_versions() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    tombstone = _record(addr, data=b"", tombstone=True)
    store, storage, peer_pool, _, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=False, handoff="node-d"),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-d": _member("node-d", "127.0.0.1:9003"),
        },
        local_store=_StoreStub(tombstone),
        remote_responses={
            "replication.write": [tombstone.to_dict(), tombstone.to_dict()]
        },
    )

    version = await store.delete(DeleteRequest(namespace=b"ns", key=b"key"))

    assert version is not None
    assert version.address == addr
    assert version.data == b""
    assert version.meta.quorum_write == 1
    assert len(storage.store.put_calls) == 1
    assert [request.kind for request in client.requests] == [
        "replication.write",
        "replication.hint",
    ]
    assert peer_pool.acquire_calls == ["node-b", "node-d"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_returns_after_quorum_without_waiting_for_slow_replicas() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"quorum")
    store, _, peer_pool, _, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-c": _member("node-c", "127.0.0.1:9002"),
        },
        local_store=_StoreStub(),
        remote_responses={"replication.write": [record.to_dict(), record.to_dict()]},
        remote_delays={"replication.write": [0.2, 0.0]},
        response_delay=0.01,
    )

    started = perf_counter()
    version = await store.put(
        PutRequest(namespace=b"ns", key=b"key", value=b"quorum", quorum_write=1)
    )
    elapsed = perf_counter() - started

    assert version.address == addr
    assert version.data == b"quorum"
    assert elapsed < 0.1
    assert peer_pool.acquire_calls == ["node-b", "node-c"]
    assert [request.kind for request in client.requests] == [
        "replication.write",
        "replication.write",
    ]
    await store.wait_complete()


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_returns_empty_list_when_remote_read_is_missing() -> None:
    store, _, peer_pool, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=True, handoff=None),),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={"replication.read": None},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version is None
    assert peer_pool.acquire_calls == ["node-b"]
    assert peer_pool.release_calls == ["node-b"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_raises_when_no_replication_targets_available() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=False, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={"replication.read": None},
    )

    with pytest.raises(
        NoReplicaAvailableError, match="preference list has no replication target"
    ) as exc_info:
        await store.get(GetRequest(namespace=b"ns", key=b"key"))
    assert exc_info.value.to_dict()["code"] == "no_replica_available"
    assert exc_info.value.to_dict()["operation"] == "read"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_skips_unreadable_preference_without_handoff() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    remote = _record(addr, data=b"remote")
    store, storage, peer_pool, _, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=False, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={"node-c": _member("node-c", "127.0.0.1:9002")},
        local_store=_StoreStub(),
        remote_responses={"replication.write": remote.to_dict()},
    )

    version = await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    assert version.address == addr
    assert version.data == b"value"
    assert storage.open_calls == []
    assert [request.kind for request in client.requests] == ["replication.write"]
    assert peer_pool.acquire_calls == ["node-c"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_raises_when_remote_response_kind_is_invalid() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"remote")

    class _BadPeerClient:
        def __init__(self, serializer: MsgPackSerializer) -> None:
            self._serializer = serializer
            self.requests: list[Envelope] = []

        async def request(self, envelope: Envelope) -> Envelope:
            self.requests.append(envelope)
            return build_envelope(
                kind="replication.write.reject",
                payload=self._serializer.encode(record.to_dict()),
                schema_id=self._serializer.schema_id,
                correlation_id=envelope.correlation_id,
            )

    serializer = MsgPackSerializer()
    client = _BadPeerClient(serializer)
    peer_pool = _PeerPoolStub(
        cast(_PeerClientStub, cast(object, client)), known_peers={"node-b"}
    )
    storage = _StorageStub(_StoreStub())
    service = LegacyStorageService(
        node_id="node-a",
        store=cast(LocalStore, storage.store),
        ae_queue=ObligationQueue(),
        placement=cast(
            PlacementStrategy,
            cast(
                object,
                _PlacementStub(
                    (Preference(node_id="node-b", readable=True, handoff=None),)
                ),
            ),
        ),
        clock=HLCClock("node-a"),
        caller=Caller(cast(PeerPool, peer_pool), serializer),
    )

    with pytest.raises(QuorumNotMetError, match="write quorum not met") as exc_info:
        await service.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))
    assert exc_info.value.to_dict()["errors"][0]["type"] == "AntiEntropyRejectError"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_hides_tombstone_record() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(_record(addr, tombstone=True)),
        remote_responses={"replication.read": None},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version is None


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_excludes_hint_record_from_visible_versions() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    hinted = _hint_record(addr, "node-b", data=b"hinted")
    store, _, peer_pool, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=True, handoff=None),),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={"replication.read": hinted.to_dict()},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version is None
    assert peer_pool.acquire_calls == ["node-b"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_forward_raises_when_peer_is_unknown() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={"replication.read": None},
    )

    with pytest.raises(
        StoreOperationError, match="read replication failed"
    ) as exc_info:
        await store.get(GetRequest(namespace=b"ns", key=b"key"))
    assert [error["message"] for error in exc_info.value.to_dict()["errors"]] == [
        "unknown peer: node-b"
    ]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_raises_when_quorum_read_not_met() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    remote = _record(addr, data=b"remote")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={"replication.read": remote.to_dict()},
    )

    with pytest.raises(StoreOperationError, match="read quorum not met") as exc_info:
        await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    payload = exc_info.value.to_dict()
    assert payload["operation"] == "read"
    assert payload["errors"][0]["message"] == "unknown peer: node-c"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_raises_when_quorum_write_not_met() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    hinted = _hint_record(addr, "node-b", data=b"hinted")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-b", readable=True, handoff="node-z"),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={"node-z": _member("node-z", "127.0.0.1:9009")},
        local_store=_StoreStub(),
        remote_responses={"replication.write": hinted.to_dict()},
    )

    with pytest.raises(StoreOperationError, match="write quorum not met") as exc_info:
        await store.put(
            PutRequest(namespace=b"ns", key=b"key", value=b"value", quorum_write=2)
        )
    payload = exc_info.value.to_dict()
    assert payload["operation"] == "write"
    assert payload["errors"][0]["message"] == "unknown peer: node-c"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_majority_tombstone_hides_live_version() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    deleted = _record(addr, tombstone=True, wall_ms=20)
    stale = _record(addr, data=b"stale", wall_ms=10)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
            Preference(node_id="node-c", readable=True, handoff=None),
        ),
        members={
            "node-b": _member("node-b", "127.0.0.1:9001"),
            "node-c": _member("node-c", "127.0.0.1:9002"),
        },
        local_store=_StoreStub(deleted),
        remote_responses={"replication.read": [deleted.to_dict(), stale.to_dict()]},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version is None


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_ignores_hinted_tombstone_when_selecting_owned_version() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    stale = _record(addr, data=b"stale", wall_ms=10)
    hinted_delete = _hint_record(
        addr, "node-c", data=b"", wall_ms=20, original_kind=TagKind.TOMBSTONE
    )
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(stale),
        remote_responses={"replication.read": hinted_delete.to_dict()},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))

    assert version == _version(addr, data=b"stale", wall_ms=10)


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_unknown_key_meets_read_quorum_with_empty_responses() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={"replication.read": None},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert version is None


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_raises_when_no_write_target_available() -> None:
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=False, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )

    with pytest.raises(
        NoReplicaAvailableError, match="preference list has no replication target"
    ) as exc_info:
        await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))
    assert exc_info.value.to_dict()["operation"] == "write"
    assert client.requests == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_counts_empty_replica_toward_read_quorum() -> None:
    """A replica holding nothing has answered, so it counts toward the quorum.

    This is the steady state of any key written while one replica was down:
    treating "I hold nothing" as a non-answer would make such keys unreadable
    at full quorum even though every replica is reachable.
    """
    addr = Address(namespace=b"ns", key=b"key")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={
            "replication.read": _record(addr, data=b"v2", wall_ms=9).to_dict()
        },
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert version == _version(addr, data=b"v2", wall_ms=9)


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_counts_disagreeing_replicas_toward_read_quorum() -> None:
    """Disagreement is not absence: both replicas answered, so the quorum holds.

    Requiring the replicas to agree would conflate "the replica set is
    reachable" with "the replica set is converged", and would reject reads
    precisely when read repair is needed to converge them.
    """
    addr = Address(namespace=b"ns", key=b"key")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(_record(addr, data=b"v1", wall_ms=3)),
        remote_responses={
            "replication.read": _record(addr, data=b"v2", wall_ms=9).to_dict()
        },
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert version == _version(addr, data=b"v2", wall_ms=9)


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_reports_unanswered_replica_as_timeout_error() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={"replication.read": record.to_dict()},
        remote_delays={"replication.read": 0.5},
        response_delay=0.01,
    )
    store._response_timeout = 0.05  # noqa: SLF001

    with pytest.raises(QuorumNotMetError, match="read quorum not met") as exc_info:
        await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    errors = exc_info.value.to_dict()["errors"]
    assert errors == [
        {"type": "TimeoutError", "message": "no response from node-b within 0.05s"}
    ]


class _HintRejectingStore(_StoreStub):
    def on_put(self, kv: KVPair) -> None:
        if (
            kv.keyspace == Keyspace.TAGS
            and Tag.from_bytes(kv.value).kind == TagKind.HINT
        ):
            raise RuntimeError("no space left on device")
        super().on_put(kv)


class _FailingStore(_StoreStub):
    def on_put(self, kv: KVPair) -> None:
        raise RuntimeError("no space left on device")


def _hints(storage: _StorageStub) -> list[Tag]:
    tags = [
        Tag.from_bytes(kv.value)
        for kv in storage.store.written
        if kv.keyspace == Keyspace.TAGS
    ]
    return [tag for tag in tags if tag.kind == TagKind.HINT]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_failed_replica_write_records_local_hint() -> None:
    """A replica believed healthy that misses a write must leave a trace.

    Placement only hands off for replicas already known to be down, so a write
    that fails against a supposedly healthy one is the case nothing else
    catches: without a local hint the replica stays silently behind until the
    next anti-entropy pass.
    """
    store, storage, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )

    await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    await store.wait_complete()
    assert storage.store.obligations == [Obligation("node-b", storage.store.record.key)]
    assert store._ae_queue.take(1) == storage.store.obligations


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_local_write_failure_does_not_record_a_hint_for_this_node() -> None:
    """A hint is a handoff: there is nobody to hand off to when we are the target."""
    store, storage, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_FailingStore(),
        remote_responses={},
    )

    with pytest.raises(StoreOperationError):
        await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    assert _hints(storage) == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_hint_write_failure_does_not_mask_the_replication_error() -> None:
    """The client must learn why replication failed, not why the hint did."""
    store, storage, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={},
        local_store=_HintRejectingStore(),
        remote_responses={},
    )

    with pytest.raises(QuorumNotMetError) as exc_info:
        await store.put(
            PutRequest(namespace=b"ns", key=b"key", value=b"value", quorum_write=2)
        )

    messages = [error["message"] for error in exc_info.value.to_dict()["errors"]]
    assert any("unknown peer: node-b" in message for message in messages)
    assert not any("no space left on device" in message for message in messages)
    assert _hints(storage) == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_slow_replica_write_is_detached_rather_than_cancelled() -> None:
    """A late write may still land; cancelling it would guarantee it never does.

    Reads are cancelled because a late answer is worthless, but a write that is
    merely slow still carries durability. Dropping it would turn a slow replica
    into one that permanently missed the write.
    """
    addr = Address(namespace=b"ns", key=b"key")
    store, storage, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-b", readable=True, handoff=None),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(),
        remote_responses={"replication.write": _record(addr, data=b"value").to_dict()},
        remote_delays={"replication.write": 0.2},
        response_delay=0.01,
    )
    store._response_timeout = 0.05  # noqa: SLF001

    await store.put(PutRequest(namespace=b"ns", key=b"key", value=b"value"))

    assert len(store._pending) == 1  # noqa: SLF001
    detached = next(iter(store._pending))  # noqa: SLF001

    await store.wait_complete()

    assert detached.cancelled() is False
    assert detached.exception() is None
    assert store._pending == set()  # noqa: SLF001
    assert _hints(storage) == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_close_is_a_no_op_without_detached_writes() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )

    await store.wait_complete()

    assert store._pending == set()  # noqa: SLF001


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_persists_the_requested_write_quorum() -> None:
    """The durability asked for is a property of the version, not a constant.

    It is recorded even when the quorum is not met: the local write is durable
    and a later repair needs to know how durable it was meant to be.
    """
    addr = Address(namespace=b"ns", key=b"key")
    local = _record(addr)
    local_store = _StoreStub(local)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=local_store,
        remote_responses={},
    )

    with pytest.raises(QuorumNotMetError):
        await store.put(
            PutRequest(namespace=b"ns", key=b"key", value=b"value", quorum_write=3)
        )

    logs = [kv for kv in local_store.written if kv.keyspace == Keyspace.LOGS]
    assert [Value.from_bytes(kv.value).quorum_write for kv in logs] == [3]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_delete_persists_the_requested_write_quorum() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    local = _record(addr, data=b"", tombstone=True)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(local),
        remote_responses={},
    )

    version = await store.delete(
        DeleteRequest(namespace=b"ns", key=b"key", quorum_write=1)
    )

    assert version is not None
    assert version.meta.quorum_write == 1


@pytest.mark.tourillon
@pytest.mark.parametrize("operation", ["put", "delete", "get", "repair"])
async def test_quorum_above_replication_factor_is_rejected_before_io(
    operation: str,
) -> None:
    local_store = _StoreStub()
    store, _, peer_pool, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=local_store,
        remote_responses={},
        replication_factor=1,
    )
    with pytest.raises(InvalidQuorumError, match=r"out of range \[1, 1\]"):
        if operation == "put":
            await store.put(
                PutRequest(namespace=b"ns", key=b"key", value=b"v", quorum_write=2)
            )
        elif operation == "delete":
            await store.delete(
                DeleteRequest(namespace=b"ns", key=b"key", quorum_write=2)
            )
        elif operation == "get":
            await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
        else:
            await store.repair(RepairRequest(token="invalid", quorum_write=2))

    assert local_store.written == []
    assert local_store.get_calls == []
    assert peer_pool.acquire_calls == []


@pytest.mark.tourillon
@pytest.mark.asyncio
@pytest.mark.parametrize("quorum", [0, -1, MAX_QUORUM + 1])
async def test_put_refuses_a_quorum_the_store_cannot_record(quorum: int) -> None:
    """A quorum outside the storable range is refused before anything is written."""
    addr = Address(namespace=b"ns", key=b"key")
    local_store = _StoreStub(_record(addr))
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=local_store,
        remote_responses={},
    )

    with pytest.raises(InvalidQuorumError) as exc_info:
        await store.put(
            PutRequest(namespace=b"ns", key=b"key", value=b"v", quorum_write=quorum)
        )

    assert exc_info.value.to_dict()["code"] == "invalid_quorum"
    assert exc_info.value.to_dict()["quorum"] == quorum
    assert local_store.written == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_delete_refuses_a_quorum_the_store_cannot_record() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )

    with pytest.raises(InvalidQuorumError):
        await store.delete(DeleteRequest(namespace=b"ns", key=b"key", quorum_write=0))


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_get_refuses_a_quorum_the_store_cannot_record() -> None:
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=_StoreStub(),
        remote_responses={},
    )

    with pytest.raises(InvalidQuorumError):
        await store.get(
            GetRequest(namespace=b"ns", key=b"key", quorum_read=MAX_QUORUM + 1)
        )


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_replicated_write_with_a_consistent_pid_is_not_flagged() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    local_store = _StoreStub()
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=local_store,
        remote_responses={},
        partitioner_pid=7,
    )

    applied = await store.write(WriteRequest(_record(addr, pid=7)))

    assert applied.written
    assert local_store.record.key.pid.value == 7


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_replicated_write_with_a_foreign_pid_is_applied() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    local_store = _StoreStub()
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-a", readable=True, handoff=None),),
        members={},
        local_store=local_store,
        remote_responses={},
        partitioner_pid=9,
    )

    applied = await store.write(WriteRequest(_record(addr, pid=7)))

    assert applied.written
    assert local_store.record.key.pid.value == 7
    assert local_store.written != []


def _two_owners() -> tuple[Preference, ...]:
    return (
        Preference(node_id="node-a", readable=True, handoff=None),
        Preference(node_id="node-b", readable=True, handoff=None),
    )


def _sent_record(envelope: Envelope) -> Any:
    return MsgPackSerializer().decode(envelope.payload)["record"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_catches_up_a_stale_replica() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    stale = _record(addr, data=b"v1", wall_ms=3)
    store, storage, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(fresh),
        remote_responses={
            "replication.read": stale.to_dict(),
            "replication.write": fresh.to_dict(),
        },
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert version == _version(addr, data=b"v2", wall_ms=9)
    assert [request.kind for request in client.requests] == ["replication.read"]
    assert storage.store.obligations == [Obligation("node-b", fresh.key)]
    assert store._ae_queue.take(1) == storage.store.obligations


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_catches_up_a_replica_holding_nothing() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    store, storage, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(fresh),
        remote_responses={
            "replication.read": None,
            "replication.write": fresh.to_dict(),
        },
    )

    await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert [request.kind for request in client.requests] == ["replication.read"]
    assert storage.store.obligations == [Obligation("node-b", fresh.key)]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_leaves_an_up_to_date_replica_alone() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    store, storage, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(fresh),
        remote_responses={"replication.read": fresh.to_dict()},
    )

    await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert [request.kind for request in client.requests] == ["replication.read"]
    assert storage.store.obligations == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_repairs_a_missed_delete() -> None:
    """A replica that missed the delete must receive the tombstone.

    Leaving it behind would let it re-propose the old value on every later
    read, so repair would resurrect the deleted key forever.
    """
    addr = Address(namespace=b"ns", key=b"key")
    tombstone = _record(addr, data=b"", tombstone=True, wall_ms=9)
    stale = _record(addr, data=b"v1", wall_ms=3)
    store, storage, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(tombstone),
        remote_responses={
            "replication.read": stale.to_dict(),
            "replication.write": tombstone.to_dict(),
        },
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert version is None
    assert [request.kind for request in client.requests] == ["replication.read"]
    assert storage.store.obligations == [Obligation("node-b", tombstone.key)]


@pytest.mark.tourillon
def test_read_repair_selects_the_elected_owned_record() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    losing = _record(addr, data=b"a", wall_ms=9)
    winning = _record(addr, data=b"z", wall_ms=9)
    tombstone = _record(addr, data=b"z", wall_ms=9, tombstone=True)
    assert LegacyStorageService._select_record([losing, winning]) == (
        LegacyStorageService._select_record([winning, losing])
    )
    hinted = Record(
        key=winning.key,
        value=winning.value,
        tag=Tag.hint(winning.tag, "node-b"),
    )
    assert LegacyStorageService._select_record([hinted, winning]) == winning
    assert LegacyStorageService._select_record([hinted]) is None
    assert LegacyStorageService._select_record([winning, tombstone]) == (
        LegacyStorageService._select_record([tombstone, winning])
    )


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_skips_a_handoff_stand_in() -> None:
    """A stand-in does not own the address; AE settles that debt."""
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    store, storage, _, _, client = _build_store(
        node_id="node-a",
        preferences=(
            Preference(node_id="node-a", readable=True, handoff=None),
            Preference(node_id="node-c", readable=False, handoff="node-b"),
        ),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(fresh),
        remote_responses={"replication.read": None},
    )

    await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert [request.kind for request in client.requests] == ["replication.read"]
    assert storage.store.obligations == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_read_repair_failure_is_logged_not_raised(caplog) -> None:
    """The read already succeeded; a failed repair must not reach the client."""
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)

    class FailingStore(_StoreStub):
        async def hint(self, record: Record, targets: list[str]) -> list[Obligation]:
            raise RuntimeError("storage unavailable")

    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=FailingStore(fresh),
        remote_responses={"replication.read": None},
    )

    version = await store.get(GetRequest(namespace=b"ns", key=b"key"))
    await store.wait_complete()

    assert version == _version(addr, data=b"v2", wall_ms=9)
    assert "read-repair" in caplog.text
    assert "storage unavailable" in caplog.text
    assert len(store._ae_queue) == 0


@pytest.mark.tourillon
async def test_read_returns_before_local_repair_is_persisted() -> None:
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowStore(_StoreStub):
        async def put(self, record: Record) -> bool:
            entered.set()
            await release.wait()
            return await super().put(record)

    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    local = SlowStore(_record(addr, data=b"v1", wall_ms=3))
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=local,
        remote_responses={"replication.read": fresh.to_dict()},
    )
    try:
        version = await asyncio.wait_for(
            store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2)), 1
        )
        await asyncio.wait_for(entered.wait(), 1)
        assert version == _version(addr, data=b"v2", wall_ms=9)
        assert local.record != fresh
        assert len(store._ae_queue) == 0
    finally:
        release.set()
        await store.wait_complete()
    assert local.record == fresh
    assert local.obligations == []


@pytest.mark.tourillon
async def test_read_repairs_local_without_local_obligation_and_queues_remote(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"new", wall_ms=9)
    stale = _record(addr, data=b"old", wall_ms=3)
    local = _StoreStub(stale)
    preferences = (
        Preference(node_id="node-a", readable=True, handoff=None),
        Preference(node_id="node-b", readable=True, handoff=None),
        Preference(node_id="node-c", readable=True, handoff=None),
    )
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=preferences,
        members={},
        local_store=local,
        remote_responses={},
    )

    async def read_from_target(target: str, address: PartitionAddress) -> Record:
        return fresh if target == "node-b" else stale

    monkeypatch.setattr(store, "_read_from_target", read_from_target)

    result = await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=3))
    await store.wait_complete()

    assert result == _version(addr, data=b"new", wall_ms=9)
    assert local.record == fresh
    assert local.obligations == [Obligation("node-c", fresh.key)]
    assert store._ae_queue.take(10) == local.obligations


@pytest.mark.tourillon
async def test_non_owner_coordinator_retains_winner_and_enqueues_repair(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    addr = Address(namespace=b"ns", key=b"key")
    fresh = _record(addr, data=b"v2", wall_ms=9)
    local = _StoreStub()
    store, _, _, _, _ = _build_store(
        node_id="node-c",
        preferences=_two_owners(),
        members={
            "node-a": _member("node-a", "127.0.0.1:9001"),
            "node-b": _member("node-b", "127.0.0.1:9002"),
        },
        local_store=local,
        remote_responses={"replication.read": fresh.to_dict()},
    )

    async def read_from_target(target: str, address: PartitionAddress) -> Record | None:
        return fresh if target == "node-a" else None

    monkeypatch.setattr(store, "_read_from_target", read_from_target)
    version = await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    await store.wait_complete()
    assert version == _version(addr, b"v2", 9)
    assert local.record == fresh
    assert local.obligations == [Obligation("node-b", fresh.key)]
    assert store._ae_queue.take(1) == local.obligations


@pytest.mark.tourillon
async def test_full_ae_queue_keeps_persisted_read_repair() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, wall_ms=9)
    store, storage, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={"replication.read": None},
    )
    store._ae_queue = ObligationQueue(capacity=1)
    other = Obligation("node-c", _record(addr, wall_ms=3).key)
    store._ae_queue.submit([other])
    store._ae_queue.backlog = False
    await store.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    await store.wait_complete()
    assert storage.store.obligations == [Obligation("node-b", record.key)]
    assert store._ae_queue.backlog
    assert store._ae_queue.overflowed == 1


def _repair_token(record: Record) -> str:
    return StorageService._encode_token(record.key)


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_copies_the_version_to_a_replica_that_lacks_it() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={
            "replication.lookup": [None, record.to_dict()],
            "replication.write": record.to_dict(),
        },
    )

    result = await store.repair(RepairRequest(token=_repair_token(record)))

    assert result.issue is RepairIssue.REPAIRED
    assert result.replicas == 2
    assert [request.kind for request in client.requests] == [
        "replication.lookup",
        "replication.write",
        "replication.lookup",
    ]
    copied = _sent_record(client.requests[1])
    assert copied["key"]["ts"]["wall_ms"] == 9


@pytest.mark.tourillon
async def test_repair_uses_handoff_as_source_but_does_not_count_it() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, pool, _, client = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=False, handoff="node-c"),),
        members={"node-c": _member("node-c", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={"replication.lookup": record.to_dict()},
    )

    with pytest.raises(QuorumNotMetError) as caught:
        await store.repair(RepairRequest(token=_repair_token(record)))

    assert caught.value.received == 0
    assert pool.acquire_calls == ["node-c", "node-c", "node-c"]
    assert [request.kind for request in client.requests] == [
        "replication.lookup",
        "replication.hint",
        "replication.lookup",
    ]


@pytest.mark.tourillon
async def test_repair_does_not_count_a_write_discarded_by_retention() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={
            "replication.lookup": None,
            "replication.write": record.to_dict(),
        },
    )

    with pytest.raises(QuorumNotMetError) as caught:
        await store.repair(RepairRequest(token=_repair_token(record), quorum_write=2))

    assert caught.value.received == 1


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_reports_already_durable_without_writing_anything() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={"replication.lookup": record.to_dict()},
    )

    result = await store.repair(
        RepairRequest(token=_repair_token(record), quorum_write=2)
    )

    assert result.issue is RepairIssue.ALREADY_DURABLE
    assert result.replicas == 2
    assert [request.kind for request in client.requests] == ["replication.lookup"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_raises_when_no_replica_holds_the_version() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={"replication.lookup": None},
    )

    with pytest.raises(VersionNotFoundError) as excinfo:
        await store.repair(RepairRequest(token=_repair_token(record)))

    # Repair copies, it never creates: nothing found means nothing written.
    assert [request.kind for request in client.requests] == ["replication.lookup"]
    assert excinfo.value.to_dict()["code"] == "version_not_found"


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_does_not_promote_a_version_only_present_as_a_hint() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    hinted = _hint_record(addr, "node-b", data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(hinted),
        remote_responses={
            "replication.lookup": None,
            "replication.write": _record(addr, data=b"v1", wall_ms=9).to_dict(),
        },
    )

    with pytest.raises(VersionNotFoundError):
        await store.repair(RepairRequest(token=_repair_token(hinted)))

    assert [request.kind for request in client.requests] == ["replication.lookup"]


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_rejects_a_token_that_is_not_a_version_key() -> None:
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={},
    )

    with pytest.raises(InvalidRepairTokenError):
        await store.repair(RepairRequest(token="not-a-token"))

    assert client.requests == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_rejects_a_token_whose_partition_id_contradicts_its_address() -> (
    None
):
    addr = Address(namespace=b"ns", key=b"key")
    foreign = _record(addr, pid=9, data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={},
        partitioner_pid=7,
    )

    with pytest.raises(InvalidRepairTokenError) as excinfo:
        await store.repair(RepairRequest(token=_repair_token(foreign)))

    assert "partition id" in excinfo.value.to_dict()["reason"]
    assert client.requests == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_rejects_a_timestamp_no_clock_here_could_have_emitted() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    future = _record(
        addr, data=b"v1", wall_ms=int(time.time() * 1000) + MAX_CLOCK_SKEW_MS * 10
    )
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={},
    )

    with pytest.raises(InvalidRepairTokenError) as excinfo:
        await store.repair(RepairRequest(token=_repair_token(future)))

    assert "clock skew" in excinfo.value.to_dict()["reason"]
    assert client.requests == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_refuses_a_quorum_the_store_cannot_record() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, client = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={},
    )

    with pytest.raises(InvalidQuorumError):
        await store.repair(RepairRequest(token=_repair_token(record), quorum_write=0))

    assert client.requests == []


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_still_reports_a_quorum_it_could_not_reach() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={"replication.lookup": None},
    )

    token = _repair_token(record)
    with pytest.raises(QuorumNotMetError) as excinfo:
        await store.repair(RepairRequest(token=token, quorum_write=2))

    # The client keeps the handle and stays free to try again.
    assert excinfo.value.to_dict()["token"] == token
    assert excinfo.value.received == 1


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_repair_raises_when_no_replica_is_available() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    record = _record(addr, data=b"v1", wall_ms=9)
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=(Preference(node_id="node-b", readable=False, handoff=None),),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(record),
        remote_responses={},
    )

    with pytest.raises(NoReplicaAvailableError):
        await store.repair(RepairRequest(token=_repair_token(record)))


@pytest.mark.tourillon
@pytest.mark.asyncio
async def test_put_quorum_failure_hands_back_a_resumable_token() -> None:
    addr = Address(namespace=b"ns", key=b"key")
    store, _, _, _, _ = _build_store(
        node_id="node-a",
        preferences=_two_owners(),
        members={"node-b": _member("node-b", "127.0.0.1:9001")},
        local_store=_StoreStub(None),
        remote_responses={},
    )

    with pytest.raises(QuorumNotMetError) as excinfo:
        await store.put(
            PutRequest(namespace=b"ns", key=b"key", value=b"v1", quorum_write=2)
        )

    token = excinfo.value.token
    assert token is not None
    key = StorageService._decode_token(token)
    assert key.address == addr
    assert key.pid.value == 7


ADDR = Address(namespace=b"ns", key=b"key")


def _storage_record(data: bytes, wall_ms: int, kind: TagKind = TagKind.LIVE) -> Record:
    return Record(
        key=Key(
            pid=Pid(7),
            address=ADDR,
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
        ),
        value=Value(data=data, quorum_write=1),
        tag=Tag(kind=kind),
    )


def _owner(node_id: str) -> Preference:
    return Preference(node_id=node_id, readable=True, handoff=None)


class _Placement:
    def __init__(self, preferences: Sequence[Preference]) -> None:
        self._preferences = tuple(preferences)
        self.replication_factor = MAX_QUORUM

    async def preference_list(self, addr: Address) -> PreferenceList:
        placement = PartitionPlacement(
            group=0,
            vnode=VNode(token=0, node_id="node-a"),
            partition=LogicalPartition(pid=7, start=0, end=1),
        )
        return PreferenceList(placement=placement, preferences=self._preferences)

    def pid_of(self, addr: Address) -> int:
        return 7


class _Store:
    def __init__(self, record: Record | None = None, fail: bool = False) -> None:
        self.record = record
        self.fail = fail
        self.puts: list[Record] = []
        self.obligations: list[Obligation] = []

    async def get(self, address: PartitionAddress) -> Record | None:
        return self.record

    async def put(self, record: Record) -> bool:
        if self.fail:
            raise RuntimeError("storage unavailable")

        self.puts.append(record)
        self.record = record
        return True

    async def hint(self, record: Record, targets: list[str]) -> list[Obligation]:
        if self.record is None or self.record.key.ts < record.key.ts:
            await self.put(record)
        obligations = [Obligation(target, record.key) for target in targets]
        self.obligations.extend(obligations)
        return obligations


class _UnusedCaller:
    async def rpc(self, peer: str, kind: str, payload: DictPayload) -> dict[str, Any]:
        raise AssertionError(f"Unexpected remote call: {kind} to {peer}")


class _Service(StorageService):
    """Answer remote reads from a table; the remote transport is not built yet."""

    def __init__(
        self, remote: Mapping[str, Record | None | Exception], **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self._remote = remote

    async def _remote_read(self, node_id: str, addr: PartitionAddress) -> Record | None:
        answer = self._remote[node_id]
        if isinstance(answer, Exception):
            raise answer

        if answer == "hang":
            await asyncio.Event().wait()

        return cast(Record | None, answer)


def _service(
    preferences: Sequence[Preference],
    store: _Store,
    remote: Mapping[str, Any],
    node_id: str = "node-a",
    queue: ObligationQueue | None = None,
) -> _Service:
    return _Service(
        remote,
        node_id=node_id,
        store=cast(LocalStore, store),
        ae_queue=ObligationQueue() if queue is None else queue,
        placement=_Placement(preferences),
        caller=cast(Caller, _UnusedCaller()),
        clock=HLCClock(node_id),
        response_delay=0.0,
        response_timeout=0.2,
    )


def _storage_version(data: bytes, wall_ms: int) -> Version:
    return Version(
        address=ADDR,
        data=data,
        meta=Meta(
            ts=HLCTimestamp(wall_ms=wall_ms, counter=0, node_id="node-a"),
            quorum_write=1,
        ),
    )


@pytest.mark.tourillon
async def test_get_returns_highest_timestamp_and_repairs_local_and_remote() -> None:
    fresh, stale = _storage_record(b"new", 9), _storage_record(b"old", 3)
    store = _Store(stale)
    queue = ObligationQueue()
    service = _service(
        [_owner("node-a"), _owner("node-b"), _owner("node-c")],
        store,
        {"node-b": fresh, "node-c": None},
        queue=queue,
    )

    version = await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=3))
    await service.wait_complete()

    assert version == _storage_version(b"new", 9)
    assert store.puts == [fresh]
    assert store.obligations == [Obligation("node-c", fresh.key)]
    assert queue.take(10) == store.obligations


@pytest.mark.tourillon
async def test_get_starts_no_repair_when_every_replica_is_current() -> None:
    fresh = _storage_record(b"new", 9)
    store = _Store(fresh)
    service = _service([_owner("node-a"), _owner("node-b")], store, {"node-b": fresh})

    await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert service._pending == set()
    assert store.puts == []
    assert store.obligations == []


@pytest.mark.tourillon
async def test_non_owner_coordinator_keeps_winner_for_remote_obligations() -> None:
    fresh = _storage_record(b"new", 9)
    store = _Store()
    service = _service(
        [_owner("node-a"), _owner("node-b")],
        store,
        {"node-a": fresh, "node-b": None},
        node_id="node-c",
    )

    await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    await service.wait_complete()

    assert store.puts == [fresh]
    assert store.obligations == [Obligation("node-b", fresh.key)]


@pytest.mark.tourillon
async def test_unanswered_local_read_is_not_repaired_without_remote_debt() -> None:
    fresh = _storage_record(b"new", 9)

    class SlowStore(_Store):
        async def get(self, address: PartitionAddress) -> Record | None:
            await asyncio.Event().wait()
            return None

    store = SlowStore()
    service = _service([_owner("node-a"), _owner("node-b")], store, {"node-b": fresh})

    version = await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=1))
    await service.wait_complete()

    assert version == _storage_version(b"new", 9)
    assert store.puts == []
    assert store.obligations == []


@pytest.mark.tourillon
async def test_tombstone_wins_and_is_hidden_from_the_client() -> None:
    tombstone = _storage_record(b"", 9, TagKind.TOMBSTONE)
    store = _Store(_storage_record(b"old", 3))
    service = _service(
        [_owner("node-a"), _owner("node-b")], store, {"node-b": tombstone}
    )

    version = await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    await service.wait_complete()

    assert version is None
    assert store.puts == [tombstone]


@pytest.mark.tourillon
async def test_handoff_stand_in_is_read_but_never_repaired() -> None:
    fresh = _storage_record(b"new", 9)
    store = _Store(fresh)
    service = _service(
        [
            _owner("node-a"),
            Preference(node_id="node-c", readable=False, handoff="node-b"),
        ],
        store,
        {"node-b": None},
    )

    await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert service._pending == set()
    assert store.obligations == []


@pytest.mark.tourillon
async def test_repair_failure_is_logged_not_raised(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = _Store(fail=True)
    service = _service(
        [_owner("node-a"), _owner("node-b")],
        store,
        {"node-b": _storage_record(b"new", 9)},
    )

    version = await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))
    await service.wait_complete()

    assert version == _storage_version(b"new", 9)
    assert "read-repair" in caplog.text
    assert "storage unavailable" in caplog.text


@pytest.mark.tourillon
async def test_quorum_not_met_reports_failures_and_timeouts() -> None:
    service = _service(
        [_owner("node-a"), _owner("node-b"), _owner("node-c")],
        _Store(),
        {"node-b": RuntimeError("down"), "node-c": "hang"},
    )

    with pytest.raises(QuorumNotMetError) as error:
        await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=2))

    assert "no response from node-c within 0.2s" in str(error.value.errors)


@pytest.mark.tourillon
async def test_read_fails_when_no_replica_answers() -> None:
    service = _service([_owner("node-b")], _Store(), {"node-b": RuntimeError("down")})

    with pytest.raises(StoreOperationError):
        await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=1))


@pytest.mark.tourillon
async def test_read_rejects_invalid_quorum_and_empty_placement() -> None:
    service = _service([], _Store(), {})

    with pytest.raises(InvalidQuorumError):
        service._validate_quorum("read", 0)

    with pytest.raises(NoReplicaAvailableError):
        await service.get(GetRequest(namespace=b"ns", key=b"key", quorum_read=1))


@pytest.mark.tourillon
def test_select_record_ignores_hints() -> None:
    owned = _storage_record(b"old", 3)
    hint = Record(
        key=_storage_record(b"new", 9).key,
        value=Value(data=b"new", quorum_write=1),
        tag=Tag.hint(Tag(kind=TagKind.LIVE), "node-b"),
    )

    assert StorageService._select_record([None, hint, owned]) == owned
    assert StorageService._select_record([hint, None]) is None
