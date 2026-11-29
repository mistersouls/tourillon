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

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import Enum, StrEnum
from typing import Any, Self

from tourlib.models.ts import WALL_MS_SIZE, HLCTimestamp
from tourlib.models.version import Address, Meta, Version
from tourlib.utils.buffer import BytesWalker
from tourlib.validation import validate_node_id_size

PID_SIZE = 4
MAX_QUORUM_WRITE = 255
MAX_VALUE_DATA_LEN = 16 * 1024 * 1024


class Keyspace(StrEnum):
    LOGS = "logs"
    TAGS = "tags"
    META = "meta"


@dataclass(frozen=True, slots=True, order=True, eq=True)
class KVRef:
    key: bytes
    keyspace: Keyspace


@dataclass(frozen=True, slots=True, order=True, eq=True)
class KVPair:
    key: bytes
    value: bytes
    keyspace: Keyspace

    def pairs(self) -> tuple[Keyspace, bytes, bytes]:
        """Return a tuple of (keyspace, key, value)."""
        return self.keyspace, self.key, self.value

    def item(self) -> tuple[bytes, bytes]:
        """Return a tuple of (key, value)."""
        return self.key, self.value


@dataclass(frozen=True, slots=True, order=True, eq=True)
class KVList:
    keyspace: Keyspace
    items: Iterable[tuple[bytes, bytes]]


@dataclass(frozen=True, slots=True, order=True, eq=True)
class KeyList:
    keyspace: Keyspace
    items: Iterable[bytes]


@dataclass(frozen=True, slots=True, eq=True, order=True)
class RawPrefix:
    raw: bytes

    def to_bytes(self) -> bytes:
        return self.raw

    @classmethod
    def from_bytes(cls, b: bytes) -> Self:
        return cls(b)


@dataclass(frozen=True, slots=True, eq=True, order=True)
class Pid:
    value: int

    def to_bytes(self) -> bytes:
        """Return a 4-byte big-endian representation of the pid."""
        return self.value.to_bytes(PID_SIZE, "big")

    @classmethod
    def from_bytes(cls, b: bytes) -> "Pid":
        """Create a Pid instance from a 4-byte big-endian representation."""
        if len(b) != PID_SIZE:
            raise ValueError(f"Expected { PID_SIZE } bytes, got {len(b)} bytes")
        return cls(int.from_bytes(b, "big"))

    @classmethod
    def walk(cls, walker: BytesWalker) -> "Pid":
        """Create a Pid instance by reading 4 bytes from a BytesWalker."""
        value = walker.read_int(PID_SIZE, "pid")
        return cls(value)


@dataclass(frozen=True, slots=True, eq=True)
class PartitionAddress:
    pid: Pid
    address: Address

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the PartitionAddress."""
        return {"pid": self.pid.value, "address": self.address.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PartitionAddress":
        """Create a PartitionAddress instance from a dictionary representation."""
        return cls(pid=Pid(data["pid"]), address=Address.from_dict(data["address"]))

    def to_bytes(self) -> bytes:
        """Return a bytes representation of the PartitionAddress."""
        return self.pid.to_bytes() + self.address.to_bytes()

    @classmethod
    def from_bytes(cls, b: bytes) -> "PartitionAddress":
        """Create a PartitionAddress instance from a bytes representation."""
        walker = BytesWalker(b)
        pid = Pid.walk(walker)
        address = Address.walk(walker)
        return cls(pid=pid, address=address)


@dataclass(frozen=True, slots=True, eq=True)
class PartitionTime:
    pid: Pid
    wall_ms: int

    def to_bytes(self) -> bytes:
        """Return a bytes representation of the PartitionTime."""
        return self.pid.to_bytes() + self.wall_ms.to_bytes(WALL_MS_SIZE, "big")

    @classmethod
    def from_bytes(cls, b: bytes) -> "PartitionTime":
        """Create a PartitionTime instance from a bytes representation."""
        if len(b) != PID_SIZE + WALL_MS_SIZE:
            raise ValueError(
                f"Expected {PID_SIZE + WALL_MS_SIZE} bytes, got {len(b)} bytes"
            )

        walker = BytesWalker(b)
        pid = Pid.walk(walker)
        wall_ms = walker.read_int(WALL_MS_SIZE, "wall_ms")
        return cls(pid=pid, wall_ms=wall_ms)

    def key(self) -> "Key":
        address = Address(key=b"", namespace=b"")
        ts = HLCTimestamp(wall_ms=self.wall_ms, counter=0, node_id="")
        return Key(pid=self.pid, address=address, ts=ts)


@dataclass(frozen=True, slots=True, eq=True)
class MetaKey:
    pid: Pid
    address: Address

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the Key."""
        return {"pid": self.pid.value, "address": self.address.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MetaKey":
        """Create a MetaKey instance from a dictionary representation."""
        return cls(pid=Pid(data["pid"]), address=Address.from_dict(data["address"]))

    def to_bytes(self) -> bytes:
        return self.pid.to_bytes() + self.address.to_bytes()

    @classmethod
    def from_bytes(cls, b: bytes) -> "MetaKey":
        walker = BytesWalker(b)
        return cls.walk(walker)

    @classmethod
    def walk(cls, walker: BytesWalker) -> "MetaKey":
        """Create a MetaKey instance from a bytes representation."""
        pid = Pid.walk(walker)
        address = Address.walk(walker)
        return cls(pid=pid, address=address)


class MetaKind(Enum):
    OBLIGATION = b"\x01"
    DIGEST = b"\x02"


@dataclass(frozen=True, slots=True, eq=True, order=True)
class Key:
    pid: Pid
    address: Address
    ts: HLCTimestamp

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the Key."""
        return {
            "pid": self.pid.value,
            "address": self.address.to_dict(),
            "ts": self.ts.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Key":
        """Create a Key instance from a dictionary representation."""
        return cls(
            pid=Pid(data["pid"]),
            address=Address.from_dict(data["address"]),
            ts=HLCTimestamp.from_dict(data["ts"]),
        )

    def to_bytes(self, ks: Keyspace) -> bytes:
        """
        Return a bytes representation of the Key.
        The order of the fields in the bytes representation depends on the keyspace:
        - For Keyspace.TAGS: pid | ts | address
        - For Keyspace.LOGS: pid | address | ts
        """
        if ks == Keyspace.TAGS:
            return self.pid.to_bytes() + self.ts.to_bytes() + self.address.to_bytes()
        if ks == Keyspace.LOGS:
            return self.pid.to_bytes() + self.address.to_bytes() + self.ts.to_bytes()
        return MetaKey(pid=self.pid, address=self.address).to_bytes()

    def to_log_bytes(self) -> bytes:
        return self.to_bytes(Keyspace.LOGS)

    def to_tag_bytes(self) -> bytes:
        return self.to_bytes(Keyspace.TAGS)

    @classmethod
    def from_bytes(cls, b: bytes, ks: Keyspace) -> "Key":
        walker = BytesWalker(b)
        return cls.walk(walker, ks)

    @classmethod
    def from_log_bytes(cls, b: bytes) -> "Key":
        return cls.from_bytes(b, Keyspace.LOGS)

    @classmethod
    def from_tag_bytes(cls, b: bytes) -> "Key":
        return cls.from_bytes(b, Keyspace.TAGS)

    @classmethod
    def walk(cls, walker: BytesWalker, ks: Keyspace) -> "Key":
        """Create a Key instance from a bytes representation."""
        if ks == Keyspace.TAGS:
            pid = Pid.walk(walker)
            ts = HLCTimestamp.walk(walker)
            address = Address.walk(walker)
            return cls(pid=pid, ts=ts, address=address)
        pid = Pid.walk(walker)
        address = Address.walk(walker)
        ts = HLCTimestamp.walk(walker)
        return cls(pid=pid, address=address, ts=ts)

    def decrement_key(self, ks: Keyspace) -> bytes:
        """
        Return the lexicographically previous key in the specified keyspace.
        """
        key = self.to_bytes(ks)

        for i in range(len(key) - 1, -1, -1):
            if key[i] != 0x00:
                return key[:i] + bytes([key[i] - 1]) + b"\xff" * (len(key) - i - 1)
        return b""

    def increment_key(self, ks: Keyspace) -> bytes:
        """
        Return the lexicographically next key in the specified keyspace.
        """
        key = self.to_bytes(ks)

        for i in range(len(key) - 1, -1, -1):
            if key[i] != 0xFF:
                return key[:i] + bytes([key[i] + 1])
        return key + b"\x00"

    def __str__(self) -> str:
        return hashlib.blake2b(self.to_bytes(Keyspace.LOGS)).hexdigest()


@dataclass(frozen=True, slots=True, eq=True)
class Value:
    data: bytes
    quorum_write: int

    def __post_init__(self) -> None:
        if len(self.data) > MAX_VALUE_DATA_LEN:
            raise OverflowError(
                f"Value.data length {len(self.data)} exceeds {MAX_VALUE_DATA_LEN} bytes"
            )

    def to_bytes(self) -> bytes:
        """Return a bytes representation of the Value."""
        quorum_bytes = self.quorum_write.to_bytes(1, "big")
        return quorum_bytes + self.data

    @classmethod
    def from_bytes(cls, b: bytes) -> "Value":
        """Create a Value instance from a bytes representation."""
        if len(b) < 1:
            raise ValueError("Input bytes too short to contain quorum_write")
        quorum_write = b[0]
        data = b[1:]
        return cls(data=data, quorum_write=quorum_write)

    @classmethod
    def walk(cls, walker: BytesWalker) -> "Value":
        """Create a Value instance by reading from a BytesWalker."""
        quorum_write = walker.read_int(1, "quorum_write")
        data = walker.read_remaining("data")
        return cls(data=data, quorum_write=quorum_write)

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the Value."""
        return {"data": self.data, "quorum_write": self.quorum_write}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Value":
        """Create a Value instance from a dictionary representation."""
        return cls(data=data["data"], quorum_write=data["quorum_write"])


class TagKind(Enum):
    LIVE = b"\x00"
    TOMBSTONE = b"\x01"
    STAGING = b"\x02"
    HINT = b"\x03"
    STALE = b"\x04"
    PHANTOM = b"\x05"
    RESERVED = b"\x06"
    META = b"\x07"

    @classmethod
    def owned(cls) -> frozenset["TagKind"]:
        """Return a frozenset of TagKinds that are considered 'owned'."""
        return frozenset({TagKind.LIVE, TagKind.TOMBSTONE})


@dataclass(frozen=True, slots=True, eq=True)
class TagPayload:
    sub: TagKind | None = None
    payload: bytes = b""

    def to_bytes(self) -> bytes:
        """Return a bytes representation of the TagPayload."""
        sub_byte = self.sub.value if self.sub else b""
        return sub_byte + self.payload

    @classmethod
    def from_bytes(cls, b: bytes) -> "TagPayload":
        """Create a TagPayload instance from a bytes representation."""
        if not b:
            return cls()
        sub = TagKind(b[0:1])
        payload = b[1:]
        return cls(sub=sub, payload=payload)

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the TagPayload."""
        return {"sub": self.sub.name if self.sub else None, "payload": self.payload}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TagPayload":
        """Create a TagPayload instance from a dictionary representation."""
        sub = TagKind[data["sub"]] if data["sub"] else None
        payload = data["payload"]
        return cls(sub=sub, payload=payload)

    def with_source_prefix(self, source: str) -> bytes:
        """
        Prefix the serialized payload with the source length and source bytes.
        Layout: len_src(2B) || src || original_payload_bytes

        The original payload is kept whole (sub-kind included) so that
        `Tag.unstaging` can restore the original tag exactly.
        """
        src = source.encode("utf-8")
        len_src = len(src).to_bytes(2, "big")
        return len_src + src + self.to_bytes()

    def extract_source_prefix(self) -> tuple[str, bytes]:
        """
        Extract the source prefix added by `with_source_prefix`.

        Returns a tuple of `(source, original_payload_bytes)`.
        """
        if len(self.payload) < 2:
            raise ValueError(
                "Source-prefixed payload too short to contain source length"
            )
        len_src = int.from_bytes(self.payload[0:2], "big")
        if len(self.payload) < 2 + len_src:
            raise ValueError("Source-prefixed payload too short to contain full source")
        src = self.payload[2 : 2 + len_src]
        return src.decode("utf-8"), self.payload[2 + len_src :]


@dataclass(frozen=True, slots=True, eq=True)
class Tag:
    kind: TagKind
    payload: TagPayload = field(default_factory=TagPayload)

    def owned(self) -> bool:
        return self.kind in frozenset({TagKind.LIVE, TagKind.TOMBSTONE})

    @classmethod
    def hint(cls, original: "Tag", node_id: str) -> "Tag":
        payload = original.payload.with_source_prefix(node_id)
        return cls(
            kind=TagKind.HINT,
            payload=TagPayload(sub=original.kind, payload=payload),
        )

    @classmethod
    def unhint(cls, hinted: "Tag", node_id: str | None = None) -> "Tag":
        """
        Reverse `Tag.hint` and recover the original Tag.

        If `node_id` is provided, validate that the hinted node id matches it.
        """
        if hinted.kind != TagKind.HINT:
            raise ValueError("Cannot unhint a non-HINT tag")

        if hinted.payload.sub is None:
            raise ValueError("Invalid HINT tag: missing original kind in payload.sub")

        hinted_node_id, original_payload = hinted.payload.extract_source_prefix()
        if node_id is not None and hinted_node_id != node_id:
            raise ValueError(
                f"Hint node id mismatch: expected '{node_id}', got '{hinted_node_id}'"
            )

        return cls(
            kind=hinted.payload.sub,
            payload=TagPayload.from_bytes(original_payload),
        )

    @classmethod
    def staging(cls, original: "Tag", source: str) -> "Tag":
        payload = original.payload.with_source_prefix(source)
        return cls(
            kind=TagKind.STAGING,
            payload=TagPayload(sub=original.kind, payload=payload),
        )

    @classmethod
    def unstaging(cls, staged: "Tag", source: str | None = None) -> "Tag":
        """
        Reverse `Tag.staging` and recover the original Tag.

        If `source` is provided, validate that the staged source matches it.
        """
        if staged.kind != TagKind.STAGING:
            raise ValueError("Cannot unstaging a non-STAGING tag")

        if staged.payload.sub is None:
            raise ValueError(
                "Invalid STAGING tag: missing original kind in payload.sub"
            )

        staged_source, original_payload = staged.payload.extract_source_prefix()
        if source is not None and staged_source != source:
            raise ValueError(
                f"Staging source mismatch: expected '{source}', got '{staged_source}'"
            )

        return cls(
            kind=staged.payload.sub,
            payload=TagPayload.from_bytes(original_payload),
        )

    def to_bytes(self) -> bytes:
        """Return a bytes representation of the Tag."""
        return self.kind.value + self.payload.to_bytes()

    @classmethod
    def from_bytes(cls, b: bytes) -> "Tag":
        """Create a Tag instance from a bytes representation."""
        if not b:
            raise ValueError("Input bytes too short to contain Tag")
        kind = TagKind(b[0:1])
        payload = TagPayload.from_bytes(b[1:])
        return cls(kind=kind, payload=payload)

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the Tag."""
        return {"kind": self.kind.name, "payload": self.payload.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Tag":
        """Create a Tag instance from a dictionary representation."""
        kind = TagKind[data["kind"]]
        payload = TagPayload.from_dict(data["payload"])
        return cls(kind=kind, payload=payload)


@dataclass(frozen=True, slots=True, eq=True)
class KeyTag:
    key: Key
    tag: Tag

    def to_bytes(self, ks: Keyspace) -> bytes:
        """Return a bytes representation of the KeyTag."""
        return self.key.to_bytes(ks) + self.tag.to_bytes()

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the KeyTag."""
        return {"key": self.key.to_dict(), "tag": self.tag.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "KeyTag":
        """Create a KeyTag instance from a dictionary representation."""
        key = Key.from_dict(data["key"])
        tag = Tag.from_dict(data["tag"])
        return cls(key=key, tag=tag)


@dataclass(frozen=True, slots=True, eq=True)
class KeyValue:
    key: Key
    value: Value

    def to_bytes(self, ks: Keyspace) -> bytes:
        """Return a bytes representation of the KeyValue."""
        return self.key.to_bytes(ks) + self.value.to_bytes()

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the KeyValue."""
        return {"key": self.key.to_dict(), "value": self.value.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "KeyValue":
        """Create a KeyValue instance from a dictionary representation."""
        key = Key.from_dict(data["key"])
        value = Value.from_dict(data["value"])
        return cls(key=key, value=value)


@dataclass(frozen=True, slots=True, eq=True)
class Record(KeyTag):
    value: Value

    def to_bytes(self, ks: Keyspace) -> bytes:
        """Return a bytes representation of the Record."""
        return self.key.to_bytes(ks) + self.value.to_bytes() + self.tag.to_bytes()

    @classmethod
    def from_bytes(cls, b: bytes, ks: Keyspace) -> "Record":
        """Create a Record instance from a bytes representation."""
        # todo(souls): to fix, value consumes the rest of the bytes
        walker = BytesWalker(b)
        key = Key.walk(walker, ks)
        value = Value.walk(walker)
        tag = Tag.from_bytes(walker.read_remaining("tag"))
        return cls(key=key, value=value, tag=tag)

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the Record."""
        return {
            "key": self.key.to_dict(),
            "value": self.value.to_dict(),
            "tag": self.tag.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Record":
        """Create a Record instance from a dictionary representation."""
        key = Key.from_dict(data["key"])
        value = Value.from_dict(data["value"])
        tag = Tag.from_dict(data["tag"])
        return cls(key=key, value=value, tag=tag)

    def kv(self, ks: Keyspace) -> KVPair:
        """Return a KVPair representation of the Record's key-value pair."""
        if ks not in (Keyspace.LOGS, Keyspace.TAGS):
            raise ValueError("Keyspace must be either LOGS or TAGS")

        value = self.value.to_bytes() if ks == Keyspace.LOGS else self.tag.to_bytes()
        return KVPair(key=self.key.to_bytes(ks), value=value, keyspace=ks)

    def version(self) -> Version:
        """Return a Version representation of the Record."""
        return Version(
            address=self.key.address,
            data=self.value.data,
            meta=Meta(ts=self.key.ts, quorum_write=self.value.quorum_write),
        )

    def size(self) -> int:
        return len(self.to_bytes(Keyspace.LOGS)) + len(self.key.to_bytes(Keyspace.TAGS))


@dataclass
class MetaStaging:
    digest: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the MetaStaging."""
        return {"digest": self.digest}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MetaStaging":
        """Create a MetaStaging instance from a dictionary representation."""
        digest = data.get("digest")
        return cls(digest=digest)


@dataclass
class MetaValue:
    staging: dict[str, MetaStaging] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the MetaValue."""
        return {
            "staging": {source: meta.to_dict() for source, meta in self.staging.items()}
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MetaValue":
        """Create a MetaValue instance from a dictionary representation."""
        staging_data = data.get("staging", {})
        staging = {
            source: MetaStaging.from_dict(meta) for source, meta in staging_data.items()
        }
        return cls(staging=staging)


@dataclass(frozen=True, slots=True, eq=True)
class ObligationPrefix:
    target: str | None = None

    def __post_init__(self) -> None:
        if self.target is not None:
            self._validate_target(self.target)

    def to_bytes(self) -> bytes:
        if self.target is None:
            return MetaKind.OBLIGATION.value
        return MetaKind.OBLIGATION.value + self._length_prefixed(
            self.target.encode("utf-8")
        )

    @classmethod
    def from_bytes(cls, b: bytes) -> "ObligationPrefix":
        walker = BytesWalker(b)

        if walker.read_int(1, "metadata kind") != MetaKind.OBLIGATION.value:
            raise ValueError("metadata key is not a replication obligation")

        if walker.end():
            target = walker.read_field("obligation target").decode("utf-8")
            return cls(target=target)

        return cls()

    @staticmethod
    def _length_prefixed(value: bytes) -> bytes:
        if len(value) > 0xFFFF:
            raise ValueError("metadata field exceeds 65535 bytes")
        return len(value).to_bytes(2, "big") + value

    @staticmethod
    def _validate_target(target: str) -> None:
        if not isinstance(target, str) or not target:
            raise ValueError("obligation target must be a non-empty string")
        validate_node_id_size(target)


@dataclass(frozen=True, slots=True, eq=True)
class Obligation:
    target: str
    key: Key

    @property
    def ts(self) -> HLCTimestamp:
        return self.key.ts

    @property
    def address(self) -> PartitionAddress:
        return PartitionAddress(self.key.pid, self.key.address)

    def to_bytes(self) -> bytes:
        prefix = ObligationPrefix(self.target).to_bytes()
        return prefix + self.key.to_tag_bytes()

    @classmethod
    def from_bytes(cls, b: bytes) -> "Obligation":
        walker = BytesWalker(b)

        if walker.read(1, "metadata kind") != MetaKind.OBLIGATION.value:
            raise ValueError("metadata key is not a replication obligation")

        try:
            target = walker.read_field("obligation target").decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("obligation target is not valid UTF-8") from exc

        key = Key.walk(walker, Keyspace.TAGS)
        if walker.read_remaining():
            raise ValueError("obligation key contains trailing bytes")

        return cls(target=target, key=key)

    def to_dict(self) -> dict[str, Any]:
        return {
            "target": self.target,
            "key": self.key.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Obligation":
        return cls(
            target=data["target"],
            key=Key.from_dict(data["key"]),
        )
