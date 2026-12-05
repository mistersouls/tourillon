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

from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from typing import Any, Self

from tourlib.exceptions import ValidationError


def _exact(data: object, cls: type) -> dict[str, Any]:
    names = {field.name for field in fields(cls)}

    if not isinstance(data, Mapping) or data.keys() != names:
        raise ValidationError(f"expected {cls.__name__} fields {sorted(names)}")

    return dict(data)


def _check(
    model: object,
    *,
    counts: tuple[str, ...] = (),
    flags: tuple[str, ...] = (),
    texts: tuple[str, ...] = (),
    optional_texts: tuple[str, ...] = (),
) -> None:
    _require(model, counts, _is_count, "a non-negative integer")
    _require(model, flags, _is_flag, "a boolean")
    _require(model, texts, _is_text, "a non-empty string")
    _require(model, optional_texts, _is_optional_text, "a non-empty string or null")


def _require(
    model: object,
    names: tuple[str, ...],
    valid: Callable[[object], bool],
    expected: str,
) -> None:
    for name in names:
        if not valid(getattr(model, name)):
            raise ValidationError(f"{name} must be {expected}")


def _is_count(value: object) -> bool:
    return type(value) is int and value >= 0


def _is_flag(value: object) -> bool:
    return type(value) is bool


def _is_text(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def _is_optional_text(value: object) -> bool:
    return value is None or _is_text(value)


@dataclass(frozen=True)
class StatusRequest:
    """Payload of node.status: the report takes no parameter."""

    @classmethod
    def from_dict(cls, data: object) -> Self:
        _exact(data, cls)
        return cls()

    def to_dict(self) -> dict[str, Any]:
        return {}


@dataclass(frozen=True)
class Failure:
    message: str
    at: str

    def __post_init__(self) -> None:
        _check(self, texts=("message", "at"))

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**_exact(data, cls))


def _failure(value: object) -> Failure | None:
    return None if value is None else Failure.from_dict(value)


def _check_failures(model: object, *names: str) -> None:
    for name in names:
        value = getattr(model, name)

        if value is not None and not isinstance(value, Failure):
            raise ValidationError(f"{name} must be a failure or null")


def _is_pid_range(item: object, previous: int, total: int) -> bool:
    """Accept an inclusive range that starts past ``previous`` + 1 (merged order)."""
    return (
        isinstance(item, tuple)
        and len(item) == 2
        and all(type(value) is int for value in item)
        and previous + 1 < item[0] <= item[1] < total
    )


@dataclass(frozen=True)
class RingStatus:
    total_partitions: int
    replicated_partitions: int
    vnode_ranges: int
    pid_ranges: tuple[tuple[int, int], ...]

    def __post_init__(self) -> None:
        _check(
            self,
            counts=("total_partitions", "replicated_partitions", "vnode_ranges"),
        )

        if self.replicated_partitions > self.total_partitions:
            raise ValidationError("replicated partitions exceed total partitions")

        self._check_pid_ranges()

    def _check_pid_ranges(self) -> None:
        if not isinstance(self.pid_ranges, tuple):
            raise ValidationError("pid_ranges must be a tuple of [first, last] pairs")

        covered = 0
        previous = -2

        for item in self.pid_ranges:
            if not _is_pid_range(item, previous, self.total_partitions):
                raise ValidationError(f"invalid partition id range: {item!r}")

            covered += item[1] - item[0] + 1
            previous = item[1]

        if covered != self.replicated_partitions:
            raise ValidationError("pid_ranges do not cover replicated_partitions")

    @property
    def replicated_percent(self) -> float:
        if not self.total_partitions:
            return 0.0

        return self.replicated_partitions / self.total_partitions * 100

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = _exact(data, cls)
        raw = document["pid_ranges"]

        if not isinstance(raw, list | tuple):
            raise ValidationError("pid_ranges must be a list of [first, last] pairs")

        document["pid_ranges"] = tuple(
            tuple(item) if isinstance(item, list | tuple) else item for item in raw
        )
        return cls(**document)


@dataclass(frozen=True)
class GossipStatus:
    members: int
    hot_running: bool
    ae_running: bool
    ae_cycles: int
    ae_diverged: int
    last_ae_peer: str | None
    last_ae_at: str | None
    bootstrap_ok: int
    bootstrap_err: int
    last_hot_failure: Failure | None
    last_ae_failure: Failure | None
    last_stop_failure: Failure | None

    def __post_init__(self) -> None:
        _check(
            self,
            counts=(
                "members",
                "ae_cycles",
                "ae_diverged",
                "bootstrap_ok",
                "bootstrap_err",
            ),
            flags=("hot_running", "ae_running"),
            optional_texts=("last_ae_peer", "last_ae_at"),
        )
        _check_failures(
            self, "last_hot_failure", "last_ae_failure", "last_stop_failure"
        )

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = _exact(data, cls)

        for name in ("last_hot_failure", "last_ae_failure", "last_stop_failure"):
            document[name] = _failure(document[name])

        return cls(**document)


@dataclass(frozen=True)
class ReplicaStatus:
    delivery_running: bool
    sweep_running: bool
    view_available: bool
    admission_open: bool
    sweeps: int
    sessions: int
    diverged: int
    pulled_versions: int
    pulled_bytes: int
    pushed_versions: int
    pushed_bytes: int
    queued: int
    in_flight: int
    backlog_pending: bool
    last_failure: Failure | None

    def __post_init__(self) -> None:
        _check(
            self,
            counts=(
                "sweeps",
                "sessions",
                "diverged",
                "pulled_versions",
                "pulled_bytes",
                "pushed_versions",
                "pushed_bytes",
                "queued",
                "in_flight",
            ),
            flags=(
                "delivery_running",
                "sweep_running",
                "view_available",
                "admission_open",
                "backlog_pending",
            ),
        )
        _check_failures(self, "last_failure")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = _exact(data, cls)
        document["last_failure"] = _failure(document["last_failure"])
        return cls(**document)


@dataclass(frozen=True)
class NodeStatus:
    observed_at: str
    node_id: str
    address: str
    phase: str
    epoch: int
    ring: RingStatus
    gossip: GossipStatus
    replica: ReplicaStatus

    def __post_init__(self) -> None:
        _check(
            self,
            counts=("epoch",),
            texts=("observed_at", "node_id", "address", "phase"),
        )

        for name, model in (
            ("ring", RingStatus),
            ("gossip", GossipStatus),
            ("replica", ReplicaStatus),
        ):
            if not isinstance(getattr(self, name), model):
                raise ValidationError(f"{name} must be a {model.__name__}")

    @staticmethod
    def now_iso() -> str:
        return datetime.now(UTC).isoformat()

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = _exact(data, cls)
        document["ring"] = RingStatus.from_dict(document["ring"])
        document["gossip"] = GossipStatus.from_dict(document["gossip"])
        document["replica"] = ReplicaStatus.from_dict(document["replica"])
        return cls(**document)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
