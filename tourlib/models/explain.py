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
from typing import Self

from tourlib.constant import MAX_KEY_LEN, MAX_NAMESPACE_LEN
from tourlib.validation import (
    payload_fields,
    validate_array,
    validate_bytes,
    validate_count,
    validate_node_id,
    validate_text,
)


@dataclass(frozen=True)
class ExplainRequest:
    namespace: bytes
    key: bytes

    def __post_init__(self) -> None:
        for name, limit in (("namespace", MAX_NAMESPACE_LEN), ("key", MAX_KEY_LEN)):
            value = validate_bytes(getattr(self, name), name)
            if len(value) > limit:
                raise ValueError(f"{name} exceeds {limit} bytes")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**payload_fields(data, "namespace", "key"))

    def to_dict(self) -> dict[str, object]:
        return {"namespace": self.namespace, "key": self.key}


@dataclass(frozen=True)
class ExplainPreference:
    node_id: str
    address: str
    phase: str
    probe: str | None

    def __post_init__(self) -> None:
        validate_node_id(self.node_id, "node_id")
        validate_text(self.address, "address", nonblank=True)
        if self.phase not in {"READY", "PAUSED", "DRAINING"}:
            raise ValueError("invalid preference phase")
        if self.probe not in {None, "UNKNOWN", "ALIVE", "SUSPECT", "DEAD"}:
            raise ValueError("invalid probe status")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**payload_fields(data, "node_id", "address", "phase", "probe"))

    def to_dict(self) -> dict[str, object]:
        return {
            "node_id": self.node_id,
            "address": self.address,
            "phase": self.phase,
            "probe": self.probe,
        }


@dataclass(frozen=True)
class ExplainReport:
    observer: str
    partition: int
    replication_factor: int
    preferences: tuple[ExplainPreference, ...]

    def __post_init__(self) -> None:
        validate_node_id(self.observer, "observer")
        validate_count(self.partition, "partition")
        validate_count(self.replication_factor, "replication_factor")
        if self.replication_factor < 1:
            raise ValueError("replication_factor must be positive")
        if not isinstance(self.preferences, tuple) or any(
            not isinstance(item, ExplainPreference) for item in self.preferences
        ):
            raise ValueError("preferences must be a tuple of preferences")
        if len(self.preferences) > self.replication_factor:
            raise ValueError("too many preferences")
        if len({item.node_id for item in self.preferences}) != len(self.preferences):
            raise ValueError("duplicate preference node")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = payload_fields(
            data, "observer", "partition", "replication_factor", "preferences"
        )
        entries = validate_array(document["preferences"], "preferences")
        return cls(
            document["observer"],
            document["partition"],
            document["replication_factor"],
            tuple(ExplainPreference.from_dict(item) for item in entries),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "observer": self.observer,
            "partition": self.partition,
            "replication_factor": self.replication_factor,
            "preferences": [item.to_dict() for item in self.preferences],
        }
