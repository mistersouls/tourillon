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

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

type GoalKind = Literal["sweep", "handoff", "sync_in", "sync_out"]


@dataclass(frozen=True)
class TransferSnapshot:
    bytes_transferred: int
    elapsed_seconds: float
    idle_seconds: float


class Goal:
    """
    Why AE sessions run, and the bytes they moved towards that purpose.

    One instance is shared by every peer session of a synchronization, across
    peers and retries. Callers record only the transfers that serve the goal:
    received records for ``sync_in``, delivered records for ``sync_out``.
    """

    def __init__(
        self, kind: GoalKind, *, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._kind: GoalKind = kind
        self._clock = clock
        self._started = self._last_transfer = clock()
        self._bytes = 0

    @property
    def kind(self) -> GoalKind:
        return self._kind

    def record(self, size: int) -> None:
        if type(size) is not int or size < 0:
            raise ValueError("transfer size must be a non-negative integer")

        if size:
            self._bytes += size
            self._last_transfer = self._clock()

    def snapshot(self) -> TransferSnapshot:
        now = self._clock()

        return TransferSnapshot(
            self._bytes, now - self._started, now - self._last_transfer
        )
