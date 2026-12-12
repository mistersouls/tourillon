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
from tourlib.models.members import MAX_MEMBER_PAGE
from tourlib.validation import (
    model_fields,
    require_array,
    validate_bytes,
    validate_node_id,
    validate_text,
    validate_uint,
)


@dataclass(frozen=True)
class ViewRequest:
    """Read up to limit members, beginning at or after start (inclusive)."""

    start: str | None
    limit: int

    def __post_init__(self) -> None:
        if self.start is not None:
            validate_node_id(self.start, "start")

        if validate_uint(self.limit, "limit", 1) > MAX_MEMBER_PAGE:
            raise ValidationError(f"limit must be <= {MAX_MEMBER_PAGE}")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True)
class MemberView:
    node_id: str
    address: str
    phase: str
    epoch: int
    token_digest: bytes

    def __post_init__(self) -> None:
        validate_node_id(self.node_id, "node_id")
        validate_text(self.address, "address")
        validate_text(self.phase, "phase")
        validate_bytes(self.token_digest, "token_digest", 32)

        if validate_uint(self.epoch, "epoch") >= 1 << 64:
            raise ValidationError("epoch must be an unsigned 64-bit integer")


@dataclass(frozen=True)
class ViewPage:
    observer: str
    members: tuple[MemberView, ...]
    next_id: str | None

    def __post_init__(self) -> None:
        validate_node_id(self.observer, "observer")
        ids = tuple(member.node_id for member in self.members)

        if ids != tuple(sorted(set(ids))):
            raise ValidationError("members must have unique IDs in ascending order")

        if self.next_id is not None:
            validate_node_id(self.next_id, "next_id")

            if not ids or self.next_id <= ids[-1]:
                raise ValidationError("next_id must be beyond the last member")

    def validate_for(self, request: ViewRequest) -> None:
        size = len(self.members)

        if size > request.limit or (self.next_id is not None and size != request.limit):
            raise ValidationError(
                "membership page does not respect the requested limit"
            )

        if (
            self.members
            and request.start is not None
            and self.members[0].node_id < request.start
        ):
            raise ValidationError("member precedes the requested start")

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "members": [asdict(m) for m in self.members],
            "next_id": self.next_id,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        rows = require_array(document, "members", MAX_MEMBER_PAGE)

        return cls(
            document["observer"],
            tuple(MemberView(**model_fields(row, MemberView)) for row in rows),
            document["next_id"],
        )
