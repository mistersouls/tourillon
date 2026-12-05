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

from dataclasses import replace

import pytest

from tests.helpers.status import make_failure, make_node_status
from tourlib.adapter import MsgPackSerializer
from tourlib.exceptions import ValidationError
from tourlib.models.status import (
    Failure,
    GossipStatus,
    NodeStatus,
    ReplicaStatus,
    RingStatus,
    StatusRequest,
)

pytestmark = pytest.mark.tourlib


def _ring(**fields: object) -> RingStatus:
    values: dict[str, object] = {
        "total_partitions": 16,
        "replicated_partitions": 6,
        "vnode_ranges": 2,
        "pid_ranges": ((0, 3), (8, 9)),
    }
    values.update(fields)
    return RingStatus(**values)  # type: ignore[arg-type]


def test_status_round_trips_through_the_serializer() -> None:
    gossip = replace(make_node_status().gossip, last_ae_failure=make_failure())
    report = make_node_status(gossip=gossip)
    serializer = MsgPackSerializer()

    decoded = NodeStatus.from_dict(
        serializer.decode(serializer.encode(report.to_dict()))
    )

    assert decoded == report
    assert report.to_dict()["ring"]["pid_ranges"] == (
        (0, 24_575),
        (40_000, 61_439),
        (80_000, 131_071),
    )


def test_status_request_is_empty() -> None:
    assert StatusRequest.from_dict({}) == StatusRequest()
    assert StatusRequest().to_dict() == {}

    with pytest.raises(ValidationError, match="StatusRequest"):
        StatusRequest.from_dict({"limit": 10})


def test_replicated_percent_handles_an_empty_grid() -> None:
    assert _ring().replicated_percent == 37.5
    assert (
        _ring(
            total_partitions=0,
            replicated_partitions=0,
            pid_ranges=(),
        ).replicated_percent
        == 0.0
    )


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"replicated_partitions": 17}, "exceed total"),
        ({"replicated_partitions": 5}, "do not cover"),
        ({"vnode_ranges": -1}, "vnode_ranges must be a non-negative integer"),
        ({"pid_ranges": [(0, 3), (8, 9)]}, "must be a tuple"),
        ({"pid_ranges": ((8, 9), (0, 3))}, "invalid partition id range"),
        ({"pid_ranges": ((0, 3), (4, 5))}, "invalid partition id range"),
        ({"pid_ranges": ((0, 3), (3, 4))}, "invalid partition id range"),
        ({"pid_ranges": ((0, 3), (14, 16))}, "invalid partition id range"),
        ({"pid_ranges": ((3, 0), (8, 9))}, "invalid partition id range"),
        ({"pid_ranges": ((0, 3), (8,))}, "invalid partition id range"),
        ({"pid_ranges": ((0, 3), (8, True))}, "invalid partition id range"),
    ],
)
def test_ring_rejects_inconsistent_partition_ranges(
    fields: dict[str, object], message: str
) -> None:
    with pytest.raises(ValidationError, match=message):
        _ring(**fields)


@pytest.mark.parametrize(
    ("section", "mutate", "message"),
    [
        ("ring", lambda doc: doc.pop("vnode_ranges"), "RingStatus"),
        ("ring", lambda doc: doc.update(pid_ranges=7), "must be a list"),
        ("gossip", lambda doc: doc.update(extra=1), "GossipStatus"),
        ("gossip", lambda doc: doc.update(hot_running="yes"), "boolean"),
        ("gossip", lambda doc: doc.update(last_ae_peer=""), "string or null"),
        (
            "gossip",
            lambda doc: doc.update(last_hot_failure={"message": "x"}),
            "Failure",
        ),
        ("replica", lambda doc: doc.update(sessions=-1), "non-negative"),
        (
            "replica",
            lambda doc: doc.update(last_failure={"message": "", "at": "t"}),
            "non-empty",
        ),
    ],
)
def test_status_decoding_rejects_malformed_sections(
    section: str, mutate, message: str
) -> None:
    document = make_node_status().to_dict()
    mutate(document[section])

    with pytest.raises(ValidationError, match=message):
        NodeStatus.from_dict(document)


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ([], "NodeStatus"),
        ({"node_id": "node-2"}, "NodeStatus"),
    ],
)
def test_status_decoding_rejects_missing_or_extra_fields(
    document: object, message: str
) -> None:
    with pytest.raises(ValidationError, match=message):
        NodeStatus.from_dict(document)


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"node_id": ""}, "node_id must be a non-empty string"),
        ({"epoch": -1}, "epoch must be a non-negative integer"),
        ({"ring": None}, "ring must be a RingStatus"),
        ({"gossip": None}, "gossip must be a GossipStatus"),
        ({"replica": None}, "replica must be a ReplicaStatus"),
    ],
)
def test_status_rejects_invalid_top_level_fields(
    fields: dict[str, object], message: str
) -> None:
    with pytest.raises(ValidationError, match=message):
        make_node_status(**fields)


def test_sections_reject_non_failure_records() -> None:
    gossip = make_node_status().gossip
    replica = make_node_status().replica

    with pytest.raises(ValidationError, match="last_stop_failure must be a failure"):
        GossipStatus(**{**gossip.__dict__, "last_stop_failure": "boom"})

    with pytest.raises(ValidationError, match="last_failure must be a failure"):
        ReplicaStatus(**{**replica.__dict__, "last_failure": "boom"})

    with pytest.raises(ValidationError, match="at must be a non-empty string"):
        Failure("boom", "")
