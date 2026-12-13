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

import re
from dataclasses import asdict, dataclass
from typing import Any, Self

from tourlib.exceptions import ValidationError
from tourlib.validation import (
    model_fields,
    require_array,
    validate_node_id,
    validate_uint,
)

MAX_VNODE_PAGE = 128
_TOKEN = re.compile(r"0x[0-9a-f]{32}")


@dataclass(frozen=True)
class VNodesRequest:
    limit: int = 20
    cursor: int | None = None

    def __post_init__(self) -> None:
        if validate_uint(self.limit, "limit", 1) > MAX_VNODE_PAGE:
            raise ValidationError(f"limit must be <= {MAX_VNODE_PAGE}")

        if self.cursor is not None and validate_uint(self.cursor, "cursor") >= 1 << 64:
            raise ValidationError("cursor must fit in an unsigned 64-bit integer")

    @classmethod
    def from_dict(cls, data: object) -> Self:
        return cls(**model_fields(data, cls))


@dataclass(frozen=True)
class VNodeEntry:
    token: str
    node_id: str
    first_pid: int | None
    last_pid: int | None
    partitions: int

    def __post_init__(self) -> None:
        if not isinstance(self.token, str) or not _TOKEN.fullmatch(self.token):
            raise ValidationError(
                "token must be 0x followed by 32 lowercase hex digits"
            )

        validate_node_id(self.node_id, "node_id")
        validate_uint(self.partitions, "partitions")

        if self.partitions == 0:
            if self.first_pid is not None or self.last_pid is not None:
                raise ValidationError("an empty arc cannot have PID bounds")
            return

        first = validate_uint(self.first_pid, "first_pid")
        last = validate_uint(self.last_pid, "last_pid")

        if first <= last and self.partitions != last - first + 1:
            raise ValidationError("partition count does not match the PID bounds")


@dataclass(frozen=True)
class VNodesPage:
    observer: str
    vnodes: tuple[VNodeEntry, ...]
    cursor: int | None

    def __post_init__(self) -> None:
        validate_node_id(self.observer, "observer")

        if self.cursor is not None:
            validate_uint(self.cursor, "cursor", 1)

        tokens = [vnode.token for vnode in self.vnodes]
        if tokens != sorted(tokens):
            raise ValidationError("vnodes must be in ascending token order")

    def validate_for(self, request: VNodesRequest) -> None:
        if len(self.vnodes) > request.limit:
            raise ValidationError("vnode page exceeded the requested limit")

        if self.cursor is not None and (
            len(self.vnodes) != request.limit
            or self.cursor != (request.cursor or 0) + len(self.vnodes)
        ):
            raise ValidationError("cursor must follow the last vnode on a full page")

    def to_dict(self) -> dict[str, Any]:
        return {
            "observer": self.observer,
            "vnodes": [asdict(vnode) for vnode in self.vnodes],
            "cursor": self.cursor,
        }

    @classmethod
    def from_dict(cls, data: object) -> Self:
        document = model_fields(data, cls)
        rows = require_array(document, "vnodes", MAX_VNODE_PAGE)

        return cls(
            observer=document["observer"],
            vnodes=tuple(VNodeEntry(**model_fields(row, VNodeEntry)) for row in rows),
            cursor=document["cursor"],
        )
