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
from dataclasses import dataclass
from typing import Any

from tourillon.core.models.member import Member
from tourlib.exceptions import ValidationError
from tourlib.validation import require_str, validate_array, validate_bool, validate_int


@dataclass
class GossipPush:
    sender: str
    hop_limit: int
    members: list[Member]

    @classmethod
    def from_document(cls, data: Mapping[str, Any]) -> "GossipPush":
        members_data = validate_array(data.get("members", []), "members")

        members: list[Member] = []
        for index, member_data in enumerate(members_data):
            if not isinstance(member_data, Mapping):
                raise ValidationError(f"members[{index}] must be a table")
            members.append(Member.from_dict(dict(member_data)))

        return cls(
            sender=require_str(data, "sender"),
            hop_limit=validate_int(data.get("hop_limit"), "hop_limit", minimum=0),
            members=members,
        )


@dataclass
class GossipPushAccept:
    sender: str
    accepted: int
    ignored: int


@dataclass
class GossipPing:
    sender: str
    fingerprint: str
    count: int

    @classmethod
    def from_document(cls, data: Mapping[str, Any]) -> "GossipPing":
        return cls(
            sender=require_str(data, "sender"),
            fingerprint=require_str(data, "fingerprint"),
            count=validate_int(data.get("count"), "count", minimum=0),
        )


@dataclass
class GossipPong:
    sender: str
    same: bool


@dataclass
class GossipNodeDigest:
    node_id: str
    epoch: int


@dataclass
class GossipDigest:
    sender: str
    has_more: bool
    after_node_id: str
    digest: list[GossipNodeDigest]

    @classmethod
    def from_document(cls, data: Mapping[str, Any]) -> "GossipDigest":
        digest_data = validate_array(data.get("digest", []), "digest")

        digest = [
            cls._parse_node_digest(item, index)
            for index, item in enumerate(digest_data)
        ]

        after_node_id = data.get("after_node_id", "")
        if not isinstance(after_node_id, str):
            raise ValidationError("after_node_id must be a string")

        return cls(
            sender=require_str(data, "sender"),
            has_more=validate_bool(data.get("has_more", False), "has_more"),
            after_node_id=after_node_id,
            digest=digest,
        )

    @staticmethod
    def _parse_node_digest(raw: Any, index: int) -> GossipNodeDigest:
        if not isinstance(raw, Mapping):
            raise ValidationError(f"digest[{index}] must be a table")
        return GossipNodeDigest(
            node_id=require_str(raw, "node_id"),
            epoch=validate_int(raw.get("epoch"), f"digest[{index}].epoch", minimum=0),
        )


@dataclass
class GossipDelta:
    sender: str
    members: list[Member]
    has_more: bool
    after_node_id: str
    wanted: list[str]
