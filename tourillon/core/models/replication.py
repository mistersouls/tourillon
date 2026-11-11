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
from typing import Any

from tourillon.core.models.storageschema import (
    Key,
    PartitionAddress,
    Record,
)


@dataclass(frozen=True, slots=True, eq=True)
class ReadRequest:
    address: PartitionAddress

    def to_dict(self) -> dict[str, Any]:
        return {"address": self.address.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReadRequest":
        return cls(address=PartitionAddress.from_dict(data["address"]))


@dataclass(frozen=True, slots=True, eq=True)
class ReadResponse:
    record: Record | None

    def to_dict(self) -> dict[str, Any]:
        return {"record": None if self.record is None else self.record.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReadResponse":
        record_data = data.get("record")
        record = None if record_data is None else Record.from_dict(record_data)
        return cls(record=record)


@dataclass(frozen=True, slots=True, eq=True)
class WriteRequest:
    record: Record

    def to_dict(self) -> dict[str, Any]:
        return {"record": self.record.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WriteRequest":
        return cls(record=Record.from_dict(data["record"]))


@dataclass(frozen=True, slots=True, eq=True)
class WriteResponse:
    written: bool

    def to_dict(self) -> dict[str, Any]:
        return {"written": self.written}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WriteResponse":
        return cls(written=data["written"])


@dataclass(frozen=True, slots=True, eq=True)
class HintRequest:
    record: Record
    target: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "record": self.record.to_dict(),
            "target": self.target,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "HintRequest":
        return cls(
            record=Record.from_dict(data["record"]),
            target=data["target"],
        )


@dataclass(frozen=True, slots=True, eq=True)
class HintResponse:
    written: bool

    def to_dict(self) -> dict[str, Any]:
        return {"written": self.written}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "HintResponse":
        return cls(written=data["written"])


@dataclass(frozen=True, slots=True, eq=True)
class LookupRequest:
    key: Key

    def to_dict(self) -> dict[str, Any]:
        return {"key": self.key.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LookupRequest":
        return cls(key=Key.from_dict(data["key"]))


@dataclass(frozen=True, slots=True, eq=True)
class LookupResponse:
    record: Record | None

    def to_dict(self) -> dict[str, Any]:
        return {"record": None if self.record is None else self.record.to_dict()}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LookupResponse":
        record_data = data.get("record")
        record = None if record_data is None else Record.from_dict(record_data)
        return cls(record=record)
