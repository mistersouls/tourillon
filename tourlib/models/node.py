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

from collections.abc import Mapping
from dataclasses import dataclass, fields
from enum import Enum
from math import isfinite
from typing import Any, ClassVar, Literal, Self

from tourlib.exceptions import ValidationError
from tourlib.validation import validate_node_id_size


def _fields(data: object, *names: str) -> Mapping[str, Any]:
    if not isinstance(data, Mapping) or data.keys() != set(names):
        raise ValidationError(f"expected payload fields {names}")

    return data


def _validate_wait(wait: object) -> None:
    if not isinstance(wait, bool):
        raise ValidationError("wait must be a boolean")


@dataclass(frozen=True)
class JoinRequest:
    seeds: tuple[str, ...] | None = None
    wait: bool = False

    def __post_init__(self) -> None:
        _validate_wait(self.wait)

        if self.seeds is not None and (
            not isinstance(self.seeds, tuple)
            or any(not isinstance(seed, str) or not seed.strip() for seed in self.seeds)
        ):
            raise ValidationError("seeds must be a tuple of non-empty strings")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = _fields(data, "seeds", "wait")
        seeds = document["seeds"]

        if seeds is not None and not isinstance(seeds, list):
            raise ValidationError("node.join seeds must be a list or null")

        return cls(None if seeds is None else tuple(seeds), document["wait"])


@dataclass(frozen=True)
class DrainRequest:
    wait: bool = False

    def __post_init__(self) -> None:
        _validate_wait(self.wait)

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(_fields(data, "wait")["wait"])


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


def _validate_node(node_id: str) -> None:
    if not isinstance(node_id, str) or not node_id:
        raise ValidationError("node_id must be a non-empty string")

    validate_node_id_size(node_id)


def _validate_message(message: str) -> None:
    if not isinstance(message, str) or not message.strip():
        raise ValidationError("message must be a non-empty string")


@dataclass(frozen=True)
class NodeAccepted:
    node_id: str
    kind: ClassVar[str] = "accept"

    def __post_init__(self) -> None:
        _validate_node(self.node_id)


@dataclass(frozen=True)
class NodeRejected:
    message: str
    kind: ClassVar[str] = "reject"

    def __post_init__(self) -> None:
        _validate_message(self.message)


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

        if self.bytes_transferred is not None and (
            type(self.bytes_transferred) is not int or self.bytes_transferred < 0
        ):
            raise ValidationError("progress bytes must be a non-negative integer")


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

        if type(self.bytes_transferred) is not int or self.bytes_transferred < 0:
            raise ValidationError("transfer bytes must be a non-negative integer")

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
        _validate_node(self.node_id)


@dataclass(frozen=True)
class NodeFailed:
    message: str
    kind: ClassVar[str] = "failed"

    def __post_init__(self) -> None:
        _validate_message(self.message)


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

    document = _fields(data, *(field.name for field in fields(model)))
    return model(**document)
