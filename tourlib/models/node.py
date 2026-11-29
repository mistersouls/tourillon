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


@dataclass
class JoinRequest:
    seeds: tuple[str, ...] | None = None

    @classmethod
    def from_dict(cls, data: object) -> "JoinRequest":
        if not isinstance(data, dict) or set(data) - {"seeds"}:
            raise ValueError("node.join request must contain only seeds")

        seeds = data.get("seeds")
        if seeds is None:
            return cls()

        if not isinstance(seeds, list) or any(
            not isinstance(seed, str) or not seed.strip() for seed in seeds
        ):
            raise ValueError("node.join seeds must be a list of non-empty strings")

        return cls(seeds=tuple(seeds))


@dataclass
class JoinResponse:
    success: bool
    message: str


@dataclass(frozen=True)
class DrainRequest:
    @classmethod
    def from_dict(cls, data: object) -> "DrainRequest":
        if not isinstance(data, dict) or data:
            raise ValueError("node.drain request must be an empty mapping")
        return cls()


@dataclass(frozen=True)
class DrainResponse:
    success: bool
    message: str
