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

"""Wire models for the read-only ``aediag.*`` operator requests and responses."""

from dataclasses import dataclass
from typing import Any, Self

from tourlib.validation import (
    model_fields,
    validate_bool,
    validate_text,
    validate_uint,
)

ROOT_COUNT_BYTES = 8
ROOT_DIGEST_BYTES = 16
ROOT_CELL_BYTES = ROOT_COUNT_BYTES + ROOT_DIGEST_BYTES
MAX_PARTITION_PAGE = 128
MAX_BUCKET_PAGE = 128
MAX_BUCKET_ID = (1 << 64) - 1


@dataclass(frozen=True, slots=True)
class PartitionsRequest:
    all: bool = False
    limit: int = 20
    cursor: int | None = None
    owned: str | None = None
    first: int | None = None
    last: int | None = None

    def __post_init__(self) -> None:
        validate_bool(self.all, "all")

        if not 1 <= validate_uint(self.limit, "limit", 1) <= MAX_PARTITION_PAGE:
            raise ValueError(f"limit must be <= {MAX_PARTITION_PAGE}")

        for name in ("cursor", "first", "last"):
            value = getattr(self, name)
            if value is not None:
                validate_uint(value, name)

        if self.owned is not None:
            validate_text(self.owned, "owned", nonblank=True)

        if (self.first is None) != (self.last is None):
            raise ValueError("first and last must be provided together")

        if self.first is not None and self.first > self.last:
            raise ValueError("first must be <= last")

    def to_dict(self) -> dict[str, Any]:
        return {
            "all": self.all,
            "limit": self.limit,
            "cursor": self.cursor,
            "owned": self.owned,
            "first": self.first,
            "last": self.last,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class PartitionRequest:
    pid: int

    def __post_init__(self) -> None:
        validate_uint(self.pid, "pid")

    def to_dict(self) -> dict[str, Any]:
        return {"pid": self.pid}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class ReplicaRoot:
    node_id: str
    root: bytes | None
    error: str | None = None

    def __post_init__(self) -> None:
        validate_text(self.node_id, "node_id")

        if self.root is not None and (
            not isinstance(self.root, bytes) or len(self.root) != ROOT_CELL_BYTES
        ):
            raise ValueError(f"root must be {ROOT_CELL_BYTES} bytes or null")

        if self.error not in (None, "timeout", "unknown"):
            raise ValueError("error must be timeout, unknown, or null")

        if (self.root is None) == (self.error is None):
            raise ValueError("exactly one of root or error must be present")

    def to_dict(self) -> dict[str, Any]:
        return {"node_id": self.node_id, "root": self.root, "error": self.error}

    @property
    def empty(self) -> bool | None:
        if self.root is None:
            return None
        return self.count == 0 and self.digest == 0

    @property
    def count(self) -> int:
        if self.root is None:
            raise ValueError("unavailable replica has no root count")
        return int.from_bytes(self.root[:ROOT_COUNT_BYTES], "big")

    @property
    def digest(self) -> int:
        if self.root is None:
            raise ValueError("unavailable replica has no root digest")
        return int.from_bytes(self.root[ROOT_COUNT_BYTES:], "big")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class PartitionRoots:
    pid: int
    replicas: tuple[ReplicaRoot, ...]

    def __post_init__(self) -> None:
        validate_uint(self.pid, "pid")
        if any(not isinstance(replica, ReplicaRoot) for replica in self.replicas):
            raise ValueError("replicas must contain ReplicaRoot values")

    def to_dict(self) -> dict[str, Any]:
        return {"pid": self.pid, "replicas": [item.to_dict() for item in self.replicas]}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        replicas = document["replicas"]
        if not isinstance(replicas, list):
            raise ValueError("replicas must be a list")
        return cls(
            pid=document["pid"],
            replicas=tuple(ReplicaRoot.from_dict(item) for item in replicas),
        )


@dataclass(frozen=True, slots=True)
class PartitionDetail:
    observer: str
    partition: PartitionRoots

    def __post_init__(self) -> None:
        validate_text(self.observer, "observer")
        if not isinstance(self.partition, PartitionRoots):
            raise ValueError("partition must be a PartitionRoots value")

    @property
    def incomplete(self) -> bool:
        return any(replica.error is not None for replica in self.partition.replicas)

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "partition": self.partition.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        return cls(
            observer=document["observer"],
            partition=PartitionRoots.from_dict(document["partition"]),
        )


@dataclass(frozen=True, slots=True)
class PartitionsPage:
    observer: str
    partitions: tuple[PartitionRoots, ...]
    cursor: int | None
    scanned: int
    incomplete: bool
    partition_count: int

    def __post_init__(self) -> None:
        validate_text(self.observer, "observer")
        validate_uint(self.partition_count, "partition_count", 1)
        if (
            self.cursor is not None
            and validate_uint(self.cursor, "cursor") >= self.partition_count
        ):
            raise ValueError("cursor must be < partition_count")
        validate_uint(self.scanned, "scanned")
        validate_bool(self.incomplete, "incomplete")
        if any(not isinstance(item, PartitionRoots) for item in self.partitions):
            raise ValueError("partitions must contain PartitionRoots values")

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "partitions": [item.to_dict() for item in self.partitions],
            "cursor": self.cursor,
            "scanned": self.scanned,
            "incomplete": self.incomplete,
            "partition_count": self.partition_count,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        partitions = document["partitions"]
        if not isinstance(partitions, list):
            raise ValueError("partitions must be a list")
        return cls(
            observer=document["observer"],
            partitions=tuple(PartitionRoots.from_dict(item) for item in partitions),
            cursor=document["cursor"],
            scanned=document["scanned"],
            incomplete=document["incomplete"],
            partition_count=document["partition_count"],
        )


@dataclass(frozen=True, slots=True)
class BucketListRequest:
    pid: int
    limit: int = 20
    cursor: int | None = None

    def __post_init__(self) -> None:
        validate_uint(self.pid, "pid")
        if not 1 <= validate_uint(self.limit, "limit", 1) <= MAX_BUCKET_PAGE:
            raise ValueError(f"limit must be <= {MAX_BUCKET_PAGE}")
        if self.cursor is not None:
            _validate_bucket_id(self.cursor, "cursor")

    def to_dict(self) -> dict[str, Any]:
        return {"pid": self.pid, "limit": self.limit, "cursor": self.cursor}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class BucketRequest:
    pid: int
    bucket_id: int

    def __post_init__(self) -> None:
        validate_uint(self.pid, "pid")
        _validate_bucket_id(self.bucket_id, "bucket_id")

    def to_dict(self) -> dict[str, Any]:
        return {"pid": self.pid, "bucket_id": self.bucket_id}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class BucketReplica:
    node_id: str
    cell: bytes | None
    error: str | None = None

    def __post_init__(self) -> None:
        validate_text(self.node_id, "node_id")
        if self.cell is not None and (
            not isinstance(self.cell, bytes) or len(self.cell) != ROOT_CELL_BYTES
        ):
            raise ValueError(f"cell must be {ROOT_CELL_BYTES} bytes or null")
        if self.error not in (None, "timeout", "unknown"):
            raise ValueError("error must be timeout, unknown, or null")
        if self.cell is not None and self.error is not None:
            raise ValueError("cell and error cannot both be present")

    @property
    def present(self) -> bool:
        return self.cell is not None

    def to_dict(self) -> dict[str, Any]:
        return {"node_id": self.node_id, "cell": self.cell, "error": self.error}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True, slots=True)
class BucketEntry:
    bucket_id: int
    replicas: tuple[BucketReplica, ...]

    def __post_init__(self) -> None:
        _validate_bucket_id(self.bucket_id, "bucket_id")
        _validate_bucket_replicas(self.replicas)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "replicas": [replica.to_dict() for replica in self.replicas],
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        replicas = document["replicas"]
        if not isinstance(replicas, list):
            raise ValueError("replicas must be a list")
        return cls(
            bucket_id=document["bucket_id"],
            replicas=tuple(BucketReplica.from_dict(item) for item in replicas),
        )


@dataclass(frozen=True, slots=True)
class BucketListPage:
    observer: str
    pid: int
    replicas: tuple[str, ...]
    buckets: tuple[BucketEntry, ...]
    cursor: int | None
    incomplete: bool

    def __post_init__(self) -> None:
        validate_text(self.observer, "observer")
        validate_uint(self.pid, "pid")
        _validate_node_ids(self.replicas)
        if any(not isinstance(bucket, BucketEntry) for bucket in self.buckets):
            raise ValueError("buckets must contain BucketEntry values")
        if any(
            tuple(replica.node_id for replica in bucket.replicas) != self.replicas
            for bucket in self.buckets
        ):
            raise ValueError("bucket replicas must match the page replica order")
        ids = tuple(bucket.bucket_id for bucket in self.buckets)
        if ids != tuple(sorted(set(ids), reverse=True)):
            raise ValueError("buckets must have unique IDs in descending order")
        if self.cursor is not None:
            _validate_bucket_id(self.cursor, "cursor")
            if not ids or self.cursor != ids[-1]:
                raise ValueError("cursor must match the last bucket ID")
        validate_bool(self.incomplete, "incomplete")

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "pid": self.pid,
            "replicas": list(self.replicas),
            "buckets": [bucket.to_dict() for bucket in self.buckets],
            "cursor": self.cursor,
            "incomplete": self.incomplete,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        replicas = document["replicas"]
        buckets = document["buckets"]
        if not isinstance(replicas, list) or not isinstance(buckets, list):
            raise ValueError("replicas and buckets must be lists")
        return cls(
            observer=document["observer"],
            pid=document["pid"],
            replicas=tuple(replicas),
            buckets=tuple(BucketEntry.from_dict(item) for item in buckets),
            cursor=document["cursor"],
            incomplete=document["incomplete"],
        )


@dataclass(frozen=True, slots=True)
class BucketDetail:
    observer: str
    pid: int
    bucket_id: int
    replicas: tuple[BucketReplica, ...]

    def __post_init__(self) -> None:
        validate_text(self.observer, "observer")
        validate_uint(self.pid, "pid")
        _validate_bucket_id(self.bucket_id, "bucket_id")
        _validate_bucket_replicas(self.replicas)

    @property
    def incomplete(self) -> bool:
        return any(replica.error is not None for replica in self.replicas)

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "pid": self.pid,
            "bucket_id": self.bucket_id,
            "replicas": [replica.to_dict() for replica in self.replicas],
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        replicas = document["replicas"]
        if not isinstance(replicas, list):
            raise ValueError("replicas must be a list")
        return cls(
            observer=document["observer"],
            pid=document["pid"],
            bucket_id=document["bucket_id"],
            replicas=tuple(BucketReplica.from_dict(item) for item in replicas),
        )


def _validate_bucket_id(value: object, name: str) -> int:
    bucket_id = validate_uint(value, name)
    if bucket_id > MAX_BUCKET_ID:
        raise ValueError(f"{name} must be <= {MAX_BUCKET_ID}")
    return bucket_id


def _validate_node_ids(node_ids: tuple[str, ...]) -> None:
    if any(not isinstance(node_id, str) or not node_id for node_id in node_ids):
        raise ValueError("replicas must contain non-empty node IDs")
    if len(set(node_ids)) != len(node_ids):
        raise ValueError("replica node IDs must be unique")


def _validate_bucket_replicas(replicas: tuple[BucketReplica, ...]) -> None:
    if any(not isinstance(replica, BucketReplica) for replica in replicas):
        raise ValueError("replicas must contain BucketReplica values")
    _validate_node_ids(tuple(replica.node_id for replica in replicas))
