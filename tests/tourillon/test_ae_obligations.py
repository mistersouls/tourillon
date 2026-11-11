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

import asyncio

import pytest

from tourillon.core.ae.obligations import ObligationQueue
from tourillon.core.models.storageschema import Key, Obligation, Pid
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon


def _obligation(target: str) -> Obligation:
    return Obligation(
        target=target,
        key=Key(
            pid=Pid(1),
            address=Address(namespace=b"ns", key=b"key"),
            ts=HLCTimestamp(wall_ms=1, counter=0, node_id="node-a"),
        ),
    )


async def test_queue_deduplicates_and_tracks_inflight_until_settled() -> None:
    queue = ObligationQueue(capacity=2)
    first, second = _obligation("node-b"), _obligation("node-c")

    assert queue.submit([first, first, second]) == 2
    assert queue.take(1) == [first]
    assert not queue.idle
    assert queue.take(2) == [second]
    queue.settle(1)
    assert not queue.idle
    queue.settle(1)
    await asyncio.wait_for(queue.wait_idle(), timeout=1)
    assert queue.idle
    assert queue.to_dict()["submitted"] == 2


async def test_queue_overflow_marks_backlog_without_claiming_acceptance() -> None:
    queue = ObligationQueue(capacity=1)
    queue.backlog = False
    first, second = _obligation("node-b"), _obligation("node-c")

    assert queue.submit([first, second]) == 1
    assert queue.backlog
    assert queue.to_dict()["overflow"] == 1
    assert queue.take(2) == [first]
    queue.settle(1)
    assert queue.submit([second]) == 1
    await asyncio.wait_for(queue.wait(), timeout=1)
    assert queue.take(1) == [second]
    queue.settle(1)


def test_queue_rejects_nonpositive_capacity() -> None:
    with pytest.raises(ValueError, match="capacity"):
        ObligationQueue(capacity=0)
