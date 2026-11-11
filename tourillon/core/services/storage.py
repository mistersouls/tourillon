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
import base64
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from tourillon.core.ae.obligations import ObligationQueue
from tourillon.core.exceptions import (
    InvalidQuorumError,
    InvalidRepairTokenError,
    NoReplicaAvailableError,
    QuorumNotMetError,
    StoreOperationError,
    VersionNotFoundError,
)
from tourillon.core.log import logger
from tourillon.core.models.ae import MAX_BATCH_BYTES
from tourillon.core.models.clock import HLCClock
from tourillon.core.models.repair import RepairIssue, RepairResult
from tourillon.core.models.replication import (
    HintRequest,
    HintResponse,
    LookupRequest,
    LookupResponse,
    ReadRequest,
    ReadResponse,
    WriteRequest,
    WriteResponse,
)
from tourillon.core.models.storageschema import (
    Key,
    Keyspace,
    PartitionAddress,
    Pid,
    Record,
    Tag,
    TagKind,
    Value,
)
from tourillon.core.partition.placement import PlacementStrategy, Preference
from tourillon.core.peer.caller import Caller
from tourillon.core.storage.local import LocalStore
from tourlib.constant import ENVELOPE_RESPONSE_TIMEOUT, MAX_CLOCK_SKEW_MS, MAX_QUORUM
from tourlib.models.kv import DeleteRequest, GetRequest, PutRequest, RepairRequest
from tourlib.models.version import Address, Version


class StorageService:
    def __init__(
        self,
        node_id: str,
        store: LocalStore,
        ae_queue: ObligationQueue,
        placement: PlacementStrategy,
        caller: Caller,
        clock: HLCClock,
        response_delay: float = 0.03,
        repair_concurrency: int = 10,
        response_timeout: float = ENVELOPE_RESPONSE_TIMEOUT,
        max_batch_bytes: int = MAX_BATCH_BYTES,
    ) -> None:
        self._node_id = node_id
        self._store = store
        self._caller = caller
        self._ae_queue = ae_queue
        self._placement = placement
        self._clock = clock
        self._response_delay = response_delay
        self._response_timeout = response_timeout
        self._max_batch_bytes = max_batch_bytes

        self._pending: set[asyncio.Task[Any]] = set()
        self._repair_gate = asyncio.Semaphore(repair_concurrency)

    async def wait_complete(self) -> None:
        if self._pending:
            await asyncio.gather(*tuple(self._pending), return_exceptions=True)

    async def get(self, request: GetRequest) -> Version | None:
        self._validate_quorum("read", request.quorum_read)
        addr = Address(key=request.key, namespace=request.namespace)
        preflist = await self._placement.preference_list(addr)
        targets = self._replication_targets(preflist.preferences)
        p_addr = PartitionAddress(
            pid=Pid(preflist.placement.partition.pid),
            address=addr,
        )
        answers, errors = await self._collect_reads(
            targets, p_addr, request.quorum_read
        )

        records = list(answers.values())
        if not records and errors:
            raise self._replication_error("read", errors)

        self._ensure_quorum(len(records), request.quorum_read, "read", errors)

        record = self._select_record(records)
        if record is not None:
            self._schedule_read_repair(record, answers, preflist.preferences)

        return self._version_from_record(record)

    async def put(self, request: PutRequest) -> Version:
        self._validate_quorum("write", request.quorum_write)
        addr = Address(key=request.key, namespace=request.namespace)
        preflist = await self._placement.preference_list(addr)
        p_addr = PartitionAddress(
            pid=Pid(preflist.placement.partition.pid),
            address=addr,
        )
        record = self._write_record(p_addr, request.value, False, request.quorum_write)
        count, errors = await self._replicate_write(
            record, preflist.preferences, request.quorum_write
        )

        token = self._encode_token(record.key)
        self._ensure_quorum(count, request.quorum_write, "write", errors, token)

        return record.version()

    async def delete(self, request: DeleteRequest) -> Version:
        self._validate_quorum("write", request.quorum_write)
        addr = Address(key=request.key, namespace=request.namespace)
        preflist = await self._placement.preference_list(addr)
        p_addr = PartitionAddress(
            pid=Pid(preflist.placement.partition.pid),
            address=addr,
        )
        record = self._write_record(p_addr, b"", True, request.quorum_write)
        count, errors = await self._replicate_write(
            record, preflist.preferences, request.quorum_write
        )

        token = self._encode_token(record.key)
        self._ensure_quorum(count, request.quorum_write, "write", errors, token)

        return record.version()

    async def repair(self, request: RepairRequest) -> RepairResult:
        self._validate_quorum("repair", request.quorum_write)
        key = self._repair_key(request.token)
        preflist = await self._placement.preference_list(key.address)
        fanout = self._repair_fanout(preflist.preferences)
        if not fanout:
            raise NoReplicaAvailableError("repair")

        async with self._repair_gate:
            return await self._run_repair(request, key, fanout)

    async def read(self, request: ReadRequest) -> ReadResponse:
        record = await self._store.get(request.address)
        return ReadResponse(record)

    async def write(self, request: WriteRequest) -> WriteResponse:
        self._clock.update(request.record.key.ts)
        written = await self._store.put(request.record)
        return WriteResponse(written)

    async def hint(self, request: HintRequest) -> HintResponse:
        self._clock.update(request.record.key.ts)
        await self._local_hint(request.record, [request.target])
        return HintResponse(written=True)

    async def lookup(self, request: LookupRequest) -> LookupResponse:
        record = await self._local_lookup(request.key)
        return LookupResponse(record)

    async def _apply_hint(self, record: Record, target: str, handoff: str) -> None:
        if self._node_id == handoff:
            await self._local_hint(record, [target])
        else:
            await self._remote_hint(record, target, handoff)

    async def _apply_write(self, record: Record, target: str) -> None:
        if self._node_id == target:
            written = await self._store.put(record)
        else:
            written = await self._remote_write(record, target)

        if not written:
            logger.warning(
                "replication.write not applied (already present or outside "
                "retention) key=%s peer=%s",
                record.key,
                target,
            )

    @staticmethod
    async def _cancel_tasks(tasks: set[asyncio.Task[Any]]) -> None:
        if not tasks:
            return

        for task in tasks:
            task.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)

    async def _collect_reads(
        self, targets: list[str], addr: PartitionAddress, quorum: int
    ) -> tuple[dict[str, Record | None], list[Exception]]:
        records: dict[str, Record | None] = {}
        errors: list[Exception] = []

        tasks = {
            asyncio.create_task(self._read_from_target(target, addr), name=target)
            for target in targets
        }

        def collect(done: set[asyncio.Task[Record | None]]) -> None:
            for task in done:
                try:
                    records[task.get_name()] = task.result()
                except Exception as exc:
                    logger.warning("replication.read failed error=%s", exc)
                    errors.append(exc)

        def quorum_met() -> bool:
            return len(records) >= quorum

        unanswered = await self._drain_tasks(
            tasks=tasks, collect=collect, stop=quorum_met, cancel_pending=True
        )
        errors.extend(self._unanswered(unanswered))
        return records, errors

    async def _collect_repair_reads(
        self,
        key: Key,
        fanout: Sequence[tuple[str, str, str | None]],
    ) -> tuple[dict[str, Record | None], list[Exception]]:
        answers: dict[str, Record | None] = {}
        errors: list[Exception] = []
        tasks = {
            asyncio.create_task(
                self._lookup_from_target(handoff or target, key), name=owner
            )
            for owner, target, handoff in fanout
        }

        def collect(done: set[asyncio.Task[Record | None]]) -> None:
            for task in done:
                try:
                    record = task.result()
                    if record is not None and record.key != key:
                        raise ValueError("replication.lookup returned another version")
                    answers[task.get_name()] = record
                except Exception as exc:
                    logger.warning("replication.read failed error=%s", exc)
                    errors.append(exc)

        unanswered = await self._drain_tasks(tasks, collect, None)
        errors.extend(self._unanswered(unanswered))
        return answers, errors

    @staticmethod
    def _decode_token(token: str) -> Key:
        """Decode a base64url token into a physical key.

        The token is the opaque handle a client hands back. It is the physical
        `TAGS` key, base64url without padding. Keeping it opaque is deliberate:
        clients and the operator CLI never need the storage schema, so the layout
        stays free to change without a wire break.
        """
        if not isinstance(token, str) or not token:
            raise ValueError("repair token must be a non-empty string")

        padding = "=" * (-len(token) % 4)

        try:
            raw = base64.urlsafe_b64decode(token + padding)
        except (ValueError, TypeError) as exc:
            raise ValueError(f"repair token is not valid base64url: {exc}") from exc

        try:
            return Key.from_bytes(raw, Keyspace.TAGS)
        except (ValueError, OverflowError, IndexError, UnicodeDecodeError) as exc:
            raise ValueError(
                f"repair token does not decode to a version key: {exc}"
            ) from exc

    def _detach(self, tasks: set[asyncio.Task[Any]]) -> None:
        for task in tasks:
            self._pending.add(task)
            task.add_done_callback(self._settle_detached)

    async def _drain_tasks(
        self,
        tasks: set[asyncio.Task[Any]],
        collect: Callable[[set[asyncio.Task[Any]]], None],
        stop: Callable[[], bool] | None = None,
        cancel_pending: bool = True,
    ) -> set[asyncio.Task[Any]]:
        stop = stop or (lambda: False)
        pending = set(tasks)

        try:
            if pending:
                done, pending = await asyncio.wait(
                    pending, timeout=self._response_delay
                )
                collect(done)

            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._response_timeout

            while pending and not stop():
                done, pending = await asyncio.wait(
                    pending,
                    timeout=max(0, deadline - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    return set(pending)

                collect(done)

            return set()
        finally:
            if cancel_pending:
                await self._cancel_tasks(pending)
            else:
                self._detach(pending)

    @staticmethod
    def _encode_token(key: Key) -> str:
        """Render a version key as the opaque handle a client hands back.

        The handle is the physical `TAGS` key, base64url without padding. Keeping
        it opaque is deliberate: clients and the operator CLI never need the
        storage schema, so the layout stays free to change without a wire break.
        """
        return (
            base64.urlsafe_b64encode(key.to_bytes(Keyspace.TAGS))
            .decode("ascii")
            .rstrip("=")
        )

    @staticmethod
    def _ensure_quorum(
        success_count: int,
        required: int,
        op: str,
        errors: Sequence[Exception] | None = None,
        token: str | None = None,
    ) -> None:
        if success_count < required:
            raise QuorumNotMetError(
                op,
                required=required,
                received=success_count,
                errors=errors or (),
                token=token,
            )

    async def _fanout_write(
        self,
        record: Record,
        targets: list[tuple[str, str | None]],
        quorum: int | None,
    ) -> tuple[int, list[Exception]]:
        count = 0
        errors: list[Exception] = []

        tasks = {
            asyncio.create_task(
                self._write_to_target(record, target, handoff),
                name=handoff if handoff is not None else target,
            )
            for target, handoff in targets
        }

        def collect(done: set[asyncio.Task[None]]) -> None:
            nonlocal count

            for task in done:
                try:
                    task.result()
                    count += 1
                except Exception as exc:
                    logger.warning("replication.write failed error=%s", exc)
                    errors.append(exc)

        def quorum_met() -> bool:
            if quorum is None:
                return False
            return count >= quorum

        unanswered = await self._drain_tasks(
            tasks=tasks, collect=collect, stop=quorum_met, cancel_pending=False
        )
        errors.extend(self._unanswered(unanswered))
        return count, errors

    def _keep_locally(
        self,
        answers: Mapping[str, Record | None],
        winner: Record,
        targets: Sequence[str],
    ) -> bool:
        """Tell whether the coordinator must store ``winner`` itself.

        It must when it answered behind the winner. Without an answer of its
        own, it only stores the winner when remote replicas are owed it: AE
        delivers obligations from the local copy.
        """
        if self._node_id not in answers:
            return bool(targets)

        local = answers[self._node_id]
        return local is None or local.key.ts < winner.key.ts

    async def _local_hint(self, record: Record, targets: list[str]) -> None:
        if not targets:
            return

        obligations = await self._store.hint(record, targets)
        self._ae_queue.submit(obligations)

    async def _local_lookup(self, key: Key) -> Record | None:
        records, _ = await self._store.read_records([key], self._max_batch_bytes)
        if records:
            return records[0]

        return None

    async def _lookup_from_target(self, node_id: str, key: Key) -> Record | None:
        if node_id == self._node_id:
            return await self._local_lookup(key)
        return await self._remote_lookup(node_id, key)

    async def _read_from_target(
        self, node_id: str, addr: PartitionAddress
    ) -> Record | None:
        if node_id == self._node_id:
            return await self._store.get(addr)
        return await self._remote_read(node_id, addr)

    async def _remote_hint(self, record: Record, target: str, handoff: str) -> None:
        await self._caller.rpc(handoff, "replication.hint", HintRequest(record, target))

    async def _remote_lookup(self, node_id: str, key: Key) -> Record | None:
        response = LookupResponse.from_dict(
            await self._caller.rpc(node_id, "replication.lookup", LookupRequest(key))
        )
        if response.record is not None:
            self._clock.update(response.record.key.ts)

        return response.record

    async def _remote_read(self, node_id: str, addr: PartitionAddress) -> Record | None:
        response = ReadResponse.from_dict(
            await self._caller.rpc(node_id, "replication.read", ReadRequest(addr))
        )
        if response.record is not None:
            self._clock.update(response.record.key.ts)

        return response.record

    async def _remote_write(self, record: Record, target: str) -> bool:
        response = WriteResponse.from_dict(
            await self._caller.rpc(target, "replication.write", WriteRequest(record))
        )
        return response.written

    @classmethod
    def _repair_fanout(
        cls,
        preferences: Sequence[Preference],
    ) -> list[tuple[str, str, str | None]]:
        fanout: list[tuple[str, str, str | None]] = []

        for entry in preferences:
            target = cls._write_target(entry)
            if target is not None:
                fanout.append((entry.node_id, target[0], target[1]))

        return fanout

    def _repair_key(self, token: str) -> Key:
        try:
            key = self._decode_token(token)
        except ValueError as exc:
            raise InvalidRepairTokenError(f"repair token is invalid: {exc}") from exc

        expected = self._placement.pid_of(key.address)
        if expected != key.pid.value:
            raise InvalidRepairTokenError(
                f"partition id {key.pid.value} does not match address (expected {expected})"
            )

        horizon = (
            max(int(time.time() * 1000), self._clock.snapshot().wall_ms)
            + MAX_CLOCK_SKEW_MS
        )
        if key.ts.wall_ms > horizon:
            raise InvalidRepairTokenError(
                f"timestamp {key.ts.wall_ms} is beyond the acceptable clock skew"
            )

        return key

    @staticmethod
    def _repair_source(records: Iterable[Record | None]) -> Record | None:
        for record in records:
            if record is not None and record.tag.owned():
                return record

        return None

    def _repair_targets(
        self,
        answers: Mapping[str, Record | None],
        preferences: Sequence[Preference],
        winner: Record,
    ) -> list[str]:
        """Select the remote owners that answered behind the winner.

        Stand-ins do not own the address, and replicas that did not answer
        are unknown, so neither is repaired. The coordinator is never a
        target: it stores the winner directly.
        """
        owners = {
            entry.node_id
            for entry in preferences
            if entry.handoff is None and entry.readable
        }
        targets = [
            node_id
            for node_id, record in answers.items()
            if node_id != self._node_id
            and node_id in owners
            and (record is None or record.key.ts < winner.key.ts)
        ]

        return sorted(targets)

    async def _replicate_write(
        self,
        record: Record,
        preferences: Sequence[Preference],
        quorum_write: int,
    ) -> tuple[int, list[Exception]]:
        targets = self._write_targets(preferences)
        if not targets:
            raise NoReplicaAvailableError("write")
        return await self._fanout_write(record, targets, quorum_write)

    @staticmethod
    def _replication_error(
        operation: str, errors: Sequence[Exception], message: str | None = None
    ) -> StoreOperationError:
        return StoreOperationError(operation=operation, errors=errors, message=message)

    @staticmethod
    def _replication_targets(preferences: Sequence[Preference]) -> list[str]:
        targets: list[str] = []
        for entry in preferences:
            if entry.handoff is not None:
                targets.append(entry.handoff)
            elif entry.readable:
                targets.append(entry.node_id)

        if not targets:
            raise NoReplicaAvailableError("read")

        return targets

    async def _run_repair(
        self,
        request: RepairRequest,
        key: Key,
        fanout: Sequence[tuple[str, str, str | None]],
    ) -> RepairResult:
        token = request.token
        answers, read_errors = await self._collect_repair_reads(key, fanout)
        source = self._repair_source(answers.values())
        if source is None:
            raise VersionNotFoundError(token)

        holders = {
            owner
            for owner, _, handoff in fanout
            if handoff is None
            and (record := answers.get(owner)) is not None
            and record.tag.owned()
        }
        missing = [
            (target, handoff)
            for owner, target, handoff in fanout
            if owner not in holders
        ]
        if not missing:
            self._ensure_quorum(
                len(holders), request.quorum_write, "repair", read_errors, token
            )
            return RepairResult(RepairIssue.ALREADY_DURABLE, len(holders), token)

        _, errors = await self._fanout_write(source, missing, None)
        confirmed, confirmation_errors = await self._collect_repair_reads(key, fanout)
        durable = sum(
            1
            for owner, _, handoff in fanout
            if handoff is None
            and (record := confirmed.get(owner)) is not None
            and record.tag.owned()
        )
        self._ensure_quorum(
            durable,
            request.quorum_write,
            "repair",
            [*read_errors, *errors, *confirmation_errors],
            token,
        )
        issue = (
            RepairIssue.REPAIRED
            if durable > len(holders)
            else RepairIssue.ALREADY_DURABLE
        )
        return RepairResult(issue, durable, token)

    def _schedule_read_repair(
        self,
        winner: Record,
        answers: Mapping[str, Record | None],
        preferences: Sequence[Preference],
    ) -> None:
        """Start a background repair only when something is behind."""
        targets = self._repair_targets(answers, preferences, winner)
        keep = self._keep_locally(answers, winner, targets)

        if keep and not targets:
            task = asyncio.create_task(
                self._store.put(winner),
                name=f"read-repair:{winner.key}",
            )
            self._detach({task})
        elif targets:
            task = asyncio.create_task(
                self._local_hint(winner, targets),
                name=f"read-repair:{winner.key}",
            )
            self._detach({task})

    @staticmethod
    def _select_record(records: Sequence[Record | None]) -> Record | None:
        return max(
            (rec for rec in records if rec is not None and rec.tag.owned()),
            key=lambda rec: (rec.key.ts, rec.to_bytes(Keyspace.TAGS)),
            default=None,
        )

    def _settle_detached(self, task: asyncio.Task[Any]) -> None:
        self._pending.discard(task)
        if task.cancelled():
            return

        exc = task.exception()
        if exc is not None:
            logger.warning(
                "background task failed task=%s error=%s", task.get_name(), exc
            )

    def _unanswered(self, tasks: set[asyncio.Task[Any]]) -> list[Exception]:
        unanswered = [
            TimeoutError(f"no response from {name} within {self._response_timeout}s")
            for name in (task.get_name() for task in tasks)
        ]
        return unanswered  # type: ignore[return-value]

    def _validate_quorum(self, operation: str, quorum: int) -> None:
        maximum = min(MAX_QUORUM, self._placement.replication_factor)
        if (
            not isinstance(quorum, int)
            or isinstance(quorum, bool)
            or not 1 <= quorum <= maximum
        ):
            raise InvalidQuorumError(operation, quorum, maximum)

    @staticmethod
    def _version_from_record(record: Record | None) -> Version | None:
        if record is None or record.tag.kind == TagKind.TOMBSTONE:
            return None

        return record.version()

    def _write_record(
        self,
        addr: PartitionAddress,
        data: bytes,
        tombstone: bool,
        quorum_write: int,
    ) -> Record:
        return Record(
            key=Key(pid=addr.pid, address=addr.address, ts=self._clock.tick()),
            value=Value(data=data, quorum_write=quorum_write),
            tag=Tag(kind=TagKind.TOMBSTONE if tombstone else TagKind.LIVE),
        )

    @staticmethod
    def _write_target(entry: Preference) -> tuple[str, str | None] | None:
        if entry.handoff is not None:
            return entry.node_id, entry.handoff

        if entry.readable:
            return entry.node_id, None

        return None

    @classmethod
    def _write_targets(
        cls, preferences: Sequence[Preference]
    ) -> list[tuple[str, str | None]]:
        targets: list[tuple[str, str | None]] = []

        for entry in preferences:
            target = cls._write_target(entry)

            if target is not None:
                targets.append(target)

        return targets

    async def _write_to_target(
        self, record: Record, target: str, handoff: str | None
    ) -> None:
        if handoff is not None:
            return await self._apply_hint(record, target, handoff)

        try:
            return await self._apply_write(record, target)
        except Exception as exc:
            try:
                await self._local_hint(record, [target])
            except Exception as hint_error:
                raise self._replication_error(
                    "write",
                    [exc, hint_error],
                    f"write and local handoff persistence failed for {target}",
                ) from exc

            raise
