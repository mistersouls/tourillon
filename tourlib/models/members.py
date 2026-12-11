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

from dataclasses import asdict, dataclass
from typing import Any, Self

from tourlib.exceptions import ValidationError
from tourlib.validation import (
    model_fields,
    require_array,
    validate_node_id,
    validate_text,
    validate_uint,
)

MAX_MEMBER_PAGE = 128


@dataclass(frozen=True)
class NodeListRequest:
    limit: int = 20
    cursor: str | None = None

    def __post_init__(self) -> None:
        if validate_uint(self.limit, "limit", 1) > MAX_MEMBER_PAGE:
            raise ValidationError(f"limit must be <= {MAX_MEMBER_PAGE}")

        if self.cursor is not None:
            validate_node_id(self.cursor, "cursor")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True)
class MemberEntry:
    node_id: str
    address: str
    phase: str
    probe: str | None
    epoch: int

    def __post_init__(self) -> None:
        validate_node_id(self.node_id, "node_id")
        validate_text(self.address, "address")
        validate_text(self.phase, "phase")

        if self.probe not in (None, "UNKNOWN", "ALIVE", "SUSPECT", "DEAD"):
            raise ValidationError("invalid probe status")

        if validate_uint(self.epoch, "epoch") >= 1 << 64:
            raise ValidationError("epoch must be an unsigned 64-bit integer")


@dataclass(frozen=True)
class NodeListPage:
    observer: str
    members: tuple[MemberEntry, ...]
    cursor: str | None

    def __post_init__(self) -> None:
        validate_node_id(self.observer, "observer")

        ids = tuple(member.node_id for member in self.members)
        if ids != tuple(sorted(set(ids))):
            raise ValidationError("members must have unique IDs in ascending order")

        if any((m.node_id == self.observer) != (m.probe is None) for m in self.members):
            raise ValidationError("only the observer must have a null probe")

        if self.cursor is not None and (not ids or self.cursor != ids[-1]):
            raise ValidationError("cursor must match the last member ID")

    def validate_for(self, request: NodeListRequest) -> None:
        if len(self.members) > request.limit:
            raise ValidationError("member page exceeded the requested limit")

        if (
            self.members
            and request.cursor is not None
            and self.members[0].node_id <= request.cursor
        ):
            raise ValidationError("member page did not advance beyond the cursor")

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "members": [asdict(member) for member in self.members],
            "cursor": self.cursor,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        rows = require_array(document, "members", MAX_MEMBER_PAGE)

        return cls(
            observer=document["observer"],
            members=tuple(
                MemberEntry(**model_fields(row, MemberEntry)) for row in rows
            ),
            cursor=document["cursor"],
        )
