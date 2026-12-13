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
import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from tourillon.core.spaces.vnode import VNode
from tourlib.exceptions import ValidationError
from tourlib.models.members import MemberView
from tourlib.validation import require_str, validate_node_id

_TOKEN = re.compile(r"(?:0[xX])?[0-9a-fA-F]{1,32}")


class MemberPhase(StrEnum):
    IDLE = "idle"
    JOINING = "joining"
    READY = "ready"
    PAUSED = "paused"
    DRAINING = "draining"
    # Deprecated: will be removed. A failed join should stay JOINING or go back
    # to IDLE, a failed drain stays DRAINING. Never part of the ring.
    FAILED = "failed"


@dataclass(frozen=True)
class Member:
    node_id: str
    peer_address: str
    epoch: int
    phase: MemberPhase
    tokens: tuple[str, ...]

    def __post_init__(self) -> None:
        validate_node_id(self.node_id, "member.node_id")
        if not isinstance(self.peer_address, str) or not self.peer_address:
            raise ValidationError("member.peer_address must be a non-empty string")
        if type(self.epoch) is not int or not 0 <= self.epoch < 2**64:
            raise ValidationError("member.epoch must be an unsigned 64-bit integer")
        if not isinstance(self.phase, MemberPhase):
            raise ValidationError("member.phase is invalid")
        if not isinstance(self.tokens, tuple) or any(
            not isinstance(token, str) or _TOKEN.fullmatch(token) is None
            for token in self.tokens
        ):
            raise ValidationError("member.tokens must contain 128-bit hex strings")

    @property
    def vnodes(self) -> list[VNode]:
        return [
            VNode(token=int(token, 16), node_id=self.node_id) for token in self.tokens
        ]

    def supersedes(self, other: "Member") -> bool:
        return self.epoch > other.epoch

    def view(self) -> MemberView:
        # Compare assignments, not gossip list order or the spelling of hex values.
        digest = hashlib.sha256()

        for token in sorted(int(value, 16) for value in self.tokens):
            digest.update(token.to_bytes(16, "big"))

        return MemberView(
            self.node_id,
            self.peer_address,
            self.phase.name,
            self.epoch,
            digest.digest(),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "peer_address": self.peer_address,
            "phase": self.phase.value,
            "epoch": self.epoch,
            "tokens": list(self.tokens),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Member":
        tokens = data.get("tokens", [])
        if not isinstance(tokens, list):
            raise ValidationError("member.tokens must be a list")
        try:
            phase = MemberPhase(data.get("phase"))
        except (ValueError, TypeError) as exc:
            raise ValidationError("member.phase is invalid") from exc

        return Member(
            node_id=require_str(data, "node_id"),
            peer_address=require_str(data, "peer_address"),
            epoch=data.get("epoch"),
            phase=phase,
            tokens=tuple(tokens),
        )
