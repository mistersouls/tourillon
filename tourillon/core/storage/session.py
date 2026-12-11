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

from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager

from tourillon.core.log import logger as _logger
from tourillon.core.models.storageschema import (
    Key,
    KeyList,
    Keyspace,
    KeyTag,
    KVList,
    KVPair,
    KVRef,
    Obligation,
    ObligationPrefix,
    PartitionAddress,
    Record,
    Tag,
    TagKind,
    Value,
)
from tourillon.core.ports.storage import Storage, Transaction
from tourillon.core.storage.cell import Bucket, DigestCell, Root, cell_keys
from tourlib.models.types import SupportsBytes

logger = _logger.storage()

# 2**22 ms ~ 70 minutes per bucket.
DEFAULT_BUCKET_SHIFT = 22


class Session:
    def __init__(
        self, txn: Transaction, bucket_shift: int = DEFAULT_BUCKET_SHIFT
    ) -> None:
        self._txn = txn
        self._bucket_shift = bucket_shift

        self._deltas: dict[bytes, DigestCell] = {}
        self._stored: dict[bytes, DigestCell] = {}

    async def get_last_record(self, address: PartitionAddress) -> Record | None:
        """Get the last record for a given partition address."""
        kv_log = await self._txn.last(Keyspace.LOGS, address).get()
        if kv_log is None:
            return None

        key = Key.from_bytes(kv_log.key, Keyspace.LOGS)
        ref = KVRef(key.to_bytes(Keyspace.TAGS), Keyspace.TAGS)
        kv_tag = await self._txn.get(ref).get()
        if kv_tag is None:
            logger.warning("No tag found for key: %s", key)
            return None

        tag = Tag.from_bytes(kv_tag.value)
        value = Value.from_bytes(kv_log.value)
        return Record(key=key, tag=tag, value=value)

    async def get_record_many(self, keys: Sequence[Key]) -> list[Record]:
        records = []

        kt_list = KeyList(Keyspace.TAGS, (key.to_bytes(Keyspace.TAGS) for key in keys))
        kv_tags = await self._txn.get_many([kt_list]).get()

        # avoid thread/event loop context switching by fetching logs in a single batch
        kv_logs = []
        for tagged in kv_tags:
            key = Key.from_bytes(tagged.key, Keyspace.TAGS)
            kv_logs.append(
                self._txn.get(KVRef(key.to_bytes(Keyspace.LOGS), Keyspace.LOGS))
            )

        for idx, tagged in enumerate(kv_tags):
            key = Key.from_bytes(tagged.key, Keyspace.TAGS)
            kv_log = await kv_logs[idx].get()
            if kv_log is None:
                logger.warning("No log found for key: %s", key)
                continue

            tag = Tag.from_bytes(tagged.value)
            value = Value.from_bytes(kv_log.value)
            records.append(Record(key=key, tag=tag, value=value))

        return records

    async def put_record(self, record: Record) -> bool:
        (written,) = await self.put_record_many([record])
        return written

    async def put_record_many(self, records: Iterable[Record]) -> list[bool]:
        if not isinstance(records, list):
            records = list(records)

        if not records:
            return []

        written = await self._insert_record_many(records)
        for record, ok in zip(records, written, strict=True):
            if ok and record.tag.kind in TagKind.owned():
                self._update_digest(record.key)

        return written

    async def delete_record_many(self, keys: Iterable[Key]) -> list[bool]:
        if not isinstance(keys, list):
            keys = list(keys)

        if not keys:
            return []

        removed = await self._remove_record_many(keys)
        for kt in removed:
            if kt is not None and kt.tag.kind in TagKind.owned():
                self._update_digest(kt.key, remove=True)

        return [kt is not None for kt in removed]

    async def list_keys(
        self,
        keyspace: Keyspace,
        prefix: SupportsBytes | None = None,
        start: bytes | None = None,
        limit: int = 64,
        reverse: bool = False,
    ) -> list[Key]:
        """List version keys in encoded-key order with an exclusive start cursor."""
        if keyspace not in (Keyspace.LOGS, Keyspace.TAGS):
            raise ValueError("keyspace must be LOGS or TAGS")

        result = self._txn.keys(
            keyspace, prefix=prefix, start=start, limit=limit, reverse=reverse
        )
        page = await result.get()
        return [Key.from_bytes(ref.key, keyspace) for ref in page]

    async def list_log_keys_many(
        self, pages: Sequence[tuple[PartitionAddress, bytes | None]], limit: int
    ) -> list[list[Key]]:
        """Fetch bounded pages for several addresses in one transaction batch."""
        results = [
            self._txn.keys(Keyspace.LOGS, prefix=address, start=cursor, limit=limit)
            for address, cursor in pages
        ]

        return [
            [Key.from_bytes(ref.key, Keyspace.LOGS) for ref in await result.get()]
            for result in results
        ]

    async def last_tags_many(self, prefixes: Iterable[SupportsBytes]) -> list[KeyTag]:
        """Get the last tags for multiple prefixes."""
        for prefix in prefixes:
            self._txn.last(Keyspace.TAGS, prefix=prefix)

        return [
            KeyTag(
                key=Key.from_bytes(kv.key, Keyspace.TAGS), tag=Tag.from_bytes(kv.value)
            )
            for kv in await self._txn.results()
            if kv is not None
        ]

    async def list_tags(
        self,
        prefix: SupportsBytes | None = None,
        start: bytes | None = None,
        limit: int = 64,
    ) -> list[KeyTag]:
        result = self._txn.list(Keyspace.TAGS, prefix=prefix, start=start, limit=limit)
        page = await result.get()
        return [
            KeyTag(
                key=Key.from_bytes(kv.key, Keyspace.TAGS), tag=Tag.from_bytes(kv.value)
            )
            for kv in page
        ]

    async def roots(self, pids: Iterable[int]) -> list[tuple[int, DigestCell]]:
        pids = tuple(pids)
        if not pids:
            return []

        items = KeyList(Keyspace.META, (Root(pid).to_bytes() for pid in pids))
        pairs = await self._txn.get_many([items]).get()
        cells = dict(Root.from_kv(pair) for pair in pairs)
        return [(pid, cells.get(pid, DigestCell())) for pid in pids]

    async def list_roots(
        self, after: int | None = None, limit: int = 64
    ) -> list[tuple[int, DigestCell]]:
        """List root digest cells for partitions in ascending order."""
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}")

        start = None if after is None else Root(after).to_bytes()
        result = self._txn.list(
            Keyspace.META, prefix=Root.prefix(), start=start, limit=limit
        )
        page = await result.get()
        return [Root.from_kv(pair) for pair in page]

    async def list_buckets(
        self,
        pid: int,
        after: int | None = None,
        limit: int = 64,
        *,
        reverse: bool = False,
    ) -> list[tuple[int, DigestCell]]:
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}")

        start = None if after is None else Bucket(pid=pid, id=after).to_bytes()
        result = self._txn.list(
            Keyspace.META,
            prefix=Bucket.prefix(pid),
            start=start,
            limit=limit,
            reverse=reverse,
        )
        page = await result.get()
        return [Bucket.from_kv(pair) for pair in page]

    async def obligation_keys(
        self, after: bytes | None = None, limit: int = 64
    ) -> list[Obligation]:
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}")

        obligations: list[Obligation] = []
        cursor = after
        while len(obligations) < limit:
            remaining = limit - len(obligations)
            result = self._txn.keys(
                Keyspace.META, prefix=ObligationPrefix(), start=cursor, limit=remaining
            )
            page = await result.get()

            for ref in page:
                try:
                    obligations.append(Obligation.from_bytes(ref.key))
                except ValueError:
                    logger.exception(
                        "storage.obligation unreadable key=%s", ref.key.hex()
                    )

            if len(page) < remaining:
                break

            cursor = page[-1].key

        return obligations

    async def remove_obligation_many(self, obligations: Sequence[Obligation]) -> int:
        if not obligations:
            return 0

        keylist = KeyList(Keyspace.META, (key.to_bytes() for key in obligations))
        deleted: list[KVPair | None] = await self._txn.delete_many([keylist]).get()
        return len([pair for pair in deleted if pair is not None])

    async def put_obligations(self, obligations: Sequence[Obligation]) -> None:
        if obligations:
            pairs = KVList(
                Keyspace.META, ((item.to_bytes(), b"") for item in obligations)
            )
            await self._txn.put_many([pairs]).get()

    async def flush(self) -> None:
        """Flush the session, committing any pending operations."""
        updates: list[tuple[bytes, bytes]] = []
        deletes: list[bytes] = []
        for key in sorted(self._deltas):
            cell = self._stored[key] + self._deltas[key]
            if cell.empty:
                deletes.append(key)
            else:
                updates.append((key, cell.to_bytes()))

        if deletes:
            self._txn.delete_many([KeyList(Keyspace.META, deletes)])
        if updates:
            self._txn.put_many([KVList(Keyspace.META, updates)])

        await self._txn.results()
        self._deltas.clear()
        self._stored.clear()

    async def _insert_record_many(self, records: list[Record]) -> list[bool]:
        """Insert multiple records into the storage."""
        if not records:
            return []

        refs = self._unknown_cells(record.key for record in records)
        pairs = self._txn.get_many([KeyList(Keyspace.META, refs)])
        self._stored.update(dict.fromkeys(refs, DigestCell()))
        for pair in await pairs.get():
            self._stored[pair.key] = DigestCell.from_bytes(pair.value)

        writes = [
            (
                self._txn.put(record.kv(Keyspace.LOGS), overwrite=False),
                self._txn.put(record.kv(Keyspace.TAGS), overwrite=False),
            )
            for record in records
        ]

        written: list[bool] = []
        for log_write, tag_write in writes:
            written.append(await log_write.get() and await tag_write.get())

        return written

    async def _remove_record_many(self, keys: list[Key]) -> list[KeyTag | None]:
        """
        Remove records and return their KeyTag in input order.

        Both the LOGS and TAGS entries are deleted for every key. A key whose
        record was absent, or already removed earlier in the same call, yields
        None. An incomplete record (only one of LOGS/TAGS present) has its
        remaining half deleted, is logged as a warning and yields None, so its
        digest contribution is left untouched.
        """
        if not keys:
            return []

        refs = self._unknown_cells(keys)
        pairs = self._txn.get_many([KeyList(Keyspace.META, refs)])
        self._stored.update(dict.fromkeys(refs, DigestCell()))
        for pair in await pairs.get():
            self._stored[pair.key] = DigestCell.from_bytes(pair.value)

        logs = KeyList(Keyspace.LOGS, (key.to_bytes(Keyspace.LOGS) for key in keys))
        tags = KeyList(Keyspace.TAGS, (key.to_bytes(Keyspace.TAGS) for key in keys))
        deleted_logs = self._txn.delete_many([logs])
        deleted_tags = self._txn.delete_many([tags])
        log_pairs = await deleted_logs.get()
        tag_pairs = await deleted_tags.get()

        removed: list[KeyTag | None] = []
        for key, log, tag in zip(keys, log_pairs, tag_pairs, strict=True):
            if (log is None) != (tag is None):
                logger.warning("Incomplete record for key: %s", key)

            if log is None or tag is None:
                removed.append(None)
                continue

            removed.append(KeyTag(key=key, tag=Tag.from_bytes(tag.value)))

        return removed

    def _unknown_cells(self, keys: Iterable[Key]) -> list[bytes]:
        refs = {ref for key in keys for ref in cell_keys(key, self._bucket_shift)}
        return sorted(refs - self._stored.keys())

    def _update_digest(self, key: Key, remove: bool = False) -> None:
        cell = DigestCell.of(key)

        for ref in cell_keys(key, self._bucket_shift):
            current = self._deltas.get(ref, DigestCell())
            self._deltas[ref] = current - cell if remove else current + cell


class SessionProvider:
    def __init__(self, storage: Storage, bucket_shift: int) -> None:
        self._storage = storage
        self._bucket_shift = bucket_shift

    @asynccontextmanager
    async def session(self, group: int, write: bool = False) -> AsyncIterator[Session]:
        transactional = await self._storage.transactional_for(group)
        async with transactional.transaction(write=write) as txn:
            session = Session(txn, self._bucket_shift)
            yield session
            if write:
                await session.flush()
