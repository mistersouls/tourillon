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

from dataclasses import dataclass, fields
from enum import Enum
from math import isfinite
from typing import ClassVar, Literal, Self

from tourlib.exceptions import ValidationError
from tourlib.validation import (
    payload_fields,
    validate_bool,
    validate_count,
    validate_node_id_size,
    validate_text,
)


@dataclass(frozen=True)
class JoinRequest:
    seeds: tuple[str, ...] | None = None
    wait: bool = False

    def __post_init__(self) -> None:
        validate_bool(self.wait, "wait")

        if self.seeds is not None and (
            not isinstance(self.seeds, tuple)
            or any(not isinstance(seed, str) or not seed.strip() for seed in self.seeds)
        ):
            raise ValidationError("seeds must be a tuple of non-empty strings")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = payload_fields(data, "seeds", "wait")
        seeds = document["seeds"]

        if seeds is not None and not isinstance(seeds, list):
            raise ValidationError("node.join seeds must be a list or null")

        return cls(None if seeds is None else tuple(seeds), document["wait"])


@dataclass(frozen=True)
class DrainRequest:
    wait: bool = False

    def __post_init__(self) -> None:
        validate_bool(self.wait, "wait")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(payload_fields(data, "wait")["wait"])


@dataclass(frozen=True)
class NodeInfoRequest:
    """Empty request payload for node.info."""

    @classmethod
    def from_dict(cls, data: object) -> Self:
        payload_fields(data)
        return cls()

    def to_dict(self) -> dict[str, object]:
        return {}


@dataclass(frozen=True)
class NodeInfo:
    node_id: str
    address: str
    phase: str
    epoch: int

    def __post_init__(self) -> None:
        validate_node_id_size(validate_text(self.node_id, "node_id"))
        validate_text(self.address, "address", nonblank=True)
        validate_text(self.phase, "phase", nonblank=True)
        validate_count(self.epoch, "epoch")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**payload_fields(data, "node_id", "address", "phase", "epoch"))

    def to_dict(self) -> dict[str, object]:
        return {
            "node_id": self.node_id,
            "address": self.address,
            "phase": self.phase,
            "epoch": self.epoch,
        }


class NodeStage(Enum):
    JOINING = "joining"
    BOOTSTRAPPED = "bootstrapped"
    SYNC_IN = "sync_in"
    SYNCED_IN = "synced_in"
    READY = "ready"
    FAILED = "failed"
    DRAINING = "draining"
    SYNC_OUT = "sync_out"
    SYNCED_OUT = "synced_out"
    IDLE = "idle"


@dataclass(frozen=True)
class NodeAccepted:
    node_id: str
    kind: ClassVar[str] = "accept"

    def __post_init__(self) -> None:
        validate_node_id_size(validate_text(self.node_id, "node_id"))


@dataclass(frozen=True)
class NodeRejected:
    message: str
    kind: ClassVar[str] = "reject"

    def __post_init__(self) -> None:
        validate_text(self.message, "message", nonblank=True)


@dataclass(frozen=True)
class NodeProgress:
    stage: NodeStage
    bytes_transferred: int | None = None
    kind: ClassVar[str] = "progress"

    def __post_init__(self) -> None:
        try:
            object.__setattr__(self, "stage", NodeStage(self.stage))
        except (TypeError, ValueError) as exc:
            raise ValidationError(f"unknown node stage: {self.stage}") from exc

        completed_sync = self.stage in (NodeStage.SYNCED_IN, NodeStage.SYNCED_OUT)

        if completed_sync != (self.bytes_transferred is not None):
            raise ValidationError(
                "completed sync progress must include transferred bytes"
            )

        if self.bytes_transferred is not None:
            validate_count(self.bytes_transferred, "progress bytes")


@dataclass(frozen=True)
class NodeTransfer:
    direction: Literal["received", "sent"]
    bytes_transferred: int
    elapsed_seconds: float
    idle_seconds: float
    kind: ClassVar[str] = "transfer"

    def __post_init__(self) -> None:
        if self.direction not in ("received", "sent"):
            raise ValidationError("transfer direction must be received or sent")

        validate_count(self.bytes_transferred, "transfer bytes")

        for name, value in (
            ("elapsed_seconds", self.elapsed_seconds),
            ("idle_seconds", self.idle_seconds),
        ):
            _validate_duration(name, value)

        if self.idle_seconds > self.elapsed_seconds:
            raise ValidationError("transfer idle time cannot exceed elapsed time")


def _validate_duration(name: str, value: float) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or value < 0
        or not isfinite(value)
    ):
        raise ValidationError(f"transfer {name} must be a finite non-negative number")


@dataclass(frozen=True)
class NodeCompleted:
    node_id: str
    kind: ClassVar[str] = "completed"

    def __post_init__(self) -> None:
        validate_node_id_size(validate_text(self.node_id, "node_id"))


@dataclass(frozen=True)
class NodeFailed:
    message: str
    kind: ClassVar[str] = "failed"

    def __post_init__(self) -> None:
        validate_text(self.message, "message", nonblank=True)


@dataclass(frozen=True)
class NodeHeartbeat:
    kind: ClassVar[str] = "heartbeat"


type NodeOperationEvent = (
    NodeAccepted
    | NodeRejected
    | NodeProgress
    | NodeTransfer
    | NodeCompleted
    | NodeFailed
    | NodeHeartbeat
)

_EVENT_MODELS: dict[str, type[NodeOperationEvent]] = {
    model.kind: model
    for model in (
        NodeAccepted,
        NodeRejected,
        NodeProgress,
        NodeTransfer,
        NodeCompleted,
        NodeFailed,
        NodeHeartbeat,
    )
}


def decode_node_event(kind: str, data: object) -> NodeOperationEvent:
    model = _EVENT_MODELS.get(kind)

    if model is None:
        raise ValidationError(f"unknown node operation event: {kind}")

    document = payload_fields(data, *(field.name for field in fields(model)))
    return model(**document)
