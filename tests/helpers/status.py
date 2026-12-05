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

from tourlib.models.status import (
    Failure,
    GossipStatus,
    NodeStatus,
    ReplicaStatus,
    RingStatus,
)


def make_node_status(**overrides: object) -> NodeStatus:
    """Build a valid node status report; ``overrides`` replace top-level fields."""
    fields: dict[str, object] = {
        "observed_at": "2026-11-29T15:48:04+00:00",
        "node_id": "node-2",
        "address": "127.0.0.1:8001",
        "phase": "READY",
        "epoch": 2,
        "ring": RingStatus(
            total_partitions=131_072,
            replicated_partitions=97_088,
            vnode_ranges=4,
            pid_ranges=((0, 24_575), (40_000, 61_439), (80_000, 131_071)),
        ),
        "gossip": GossipStatus(
            members=2,
            hot_running=True,
            ae_running=True,
            ae_cycles=46,
            ae_diverged=1,
            last_ae_peer="node-1",
            last_ae_at="2026-11-29T15:47:38+00:00",
            bootstrap_ok=1,
            bootstrap_err=0,
            last_hot_failure=None,
            last_ae_failure=None,
            last_stop_failure=None,
        ),
        "replica": ReplicaStatus(
            delivery_running=True,
            sweep_running=True,
            view_available=True,
            admission_open=True,
            sweeps=42,
            sessions=318,
            diverged=7,
            pulled_versions=125,
            pulled_bytes=2_516_582,
            pushed_versions=84,
            pushed_bytes=870_400,
            queued=12,
            in_flight=2,
            backlog_pending=True,
            last_failure=None,
        ),
    }
    fields.update(overrides)
    return NodeStatus(**fields)


def make_failure(message: str = "peer unreachable") -> Failure:
    return Failure(message, "2026-11-29T15:40:00+00:00")
