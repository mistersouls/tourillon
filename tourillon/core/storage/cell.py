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
from dataclasses import dataclass

from tourillon.core.models.storageschema import (
    Key,
    Keyspace,
    KVPair,
    MetaKind,
    Pid,
    RawPrefix,
)
from tourlib.utils import BytesWalker

_ROOT = b"\x00"
_BUCKET = b"\x01"
_COUNT_SIZE: int = 8
BUCKET_SIZE: int = 8
DIGEST_SIZE: int = 16
ROOT_PREFIX: bytes = MetaKind.DIGEST.value + _ROOT  # type: ignore
BUCKET_PREFIX: bytes = MetaKind.DIGEST.value + _BUCKET  # type: ignore


@dataclass(frozen=True, slots=True, eq=True, order=True)
class Root:
    pid: int

    def to_bytes(self) -> bytes:
        """Convert the Root instance to bytes."""
        return ROOT_PREFIX + Pid(self.pid).to_bytes()

    @classmethod
    def from_bytes(cls, data: bytes) -> "Root":
        """Create a Root instance from bytes."""
        if not data.startswith(ROOT_PREFIX):
            raise ValueError("Invalid root prefix")
        pid = Pid.from_bytes(data[len(ROOT_PREFIX) :])
        return cls(pid=pid.value)

    @staticmethod
    def prefix() -> RawPrefix:
        return RawPrefix(ROOT_PREFIX)

    @classmethod
    def from_kv(cls, kv: KVPair) -> tuple[int, "DigestCell"]:
        root = cls.from_bytes(kv.key)
        digest = DigestCell.from_bytes(kv.value)
        return root.pid, digest


@dataclass(frozen=True, slots=True, eq=True, order=True)
class Bucket:
    id: int
    pid: int

    def to_bytes(self) -> bytes:
        """Convert the Bucket instance to bytes."""
        return self.prefix(self.pid).to_bytes() + self.id.to_bytes(BUCKET_SIZE, "big")

    @classmethod
    def from_bytes(cls, data: bytes) -> "Bucket":
        """Create a Bucket instance from bytes."""
        if not data.startswith(BUCKET_PREFIX):
            raise ValueError("Invalid bucket prefix")

        walker = BytesWalker(data[len(BUCKET_PREFIX) :])
        pid = Pid.walk(walker)
        bucket_id = walker.read_int(BUCKET_SIZE, "bucket_id")
        return cls(id=bucket_id, pid=pid.value)

    def bounds(self, shift: int) -> tuple[int, int]:
        lo = self.id << shift
        hi = (self.id + 1) << shift
        return lo, hi

    @staticmethod
    def prefix(pid: int) -> RawPrefix:
        return RawPrefix(BUCKET_PREFIX + Pid(pid).to_bytes())

    @classmethod
    def from_kv(cls, kv: KVPair) -> tuple[int, "DigestCell"]:
        bucket = Bucket.from_bytes(kv.key)
        digest = DigestCell.from_bytes(kv.value)
        return bucket.id, digest


@dataclass(frozen=True, slots=True, order=True)
class DigestCell:
    """Order-independent fingerprint of a set of version keys."""

    count: int = 0
    digest: int = 0

    @classmethod
    def of(cls, key: Key) -> "DigestCell":
        hasher = hashlib.blake2b(key.to_bytes(Keyspace.TAGS), digest_size=DIGEST_SIZE)
        return cls(count=1, digest=int.from_bytes(hasher.digest(), "big"))

    def __add__(self, other: "DigestCell") -> "DigestCell":
        return DigestCell(self.count + other.count, self.digest ^ other.digest)

    def __sub__(self, other: "DigestCell") -> "DigestCell":
        return DigestCell(self.count - other.count, self.digest ^ other.digest)

    @property
    def empty(self) -> bool:
        return self.count == 0 and self.digest == 0

    def to_bytes(self) -> bytes:
        return self.count.to_bytes(_COUNT_SIZE, "big") + self.digest.to_bytes(
            DIGEST_SIZE, "big"
        )

    @classmethod
    def from_bytes(cls, b: bytes) -> "DigestCell":
        total_size = _COUNT_SIZE + DIGEST_SIZE
        if len(b) != total_size:
            raise ValueError(f"digest cell must be {total_size} bytes, got {len(b)}")

        return cls(
            count=int.from_bytes(b[:_COUNT_SIZE], "big"),
            digest=int.from_bytes(b[_COUNT_SIZE:], "big"),
        )


def cell_keys(key: Key, bucket_shift: int) -> tuple[bytes, bytes]:
    """Return the root and bucket keys for a given key."""
    pid = key.pid.value
    root = Root(pid)
    bucket = Bucket(id=key.ts.wall_ms >> bucket_shift, pid=pid)
    return root.to_bytes(), bucket.to_bytes()
