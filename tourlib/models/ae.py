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
