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

from dataclasses import FrozenInstanceError

import pytest

from tourlib.adapter import MsgPackSerializer
from tourlib.exceptions import ValidationError
from tourlib.models.node import (
    DrainRequest,
    JoinRequest,
    NodeAccepted,
    NodeCompleted,
    NodeFailed,
    NodeHeartbeat,
    NodeOperationEvent,
    NodeProgress,
    NodeRejected,
    NodeStage,
    NodeTransfer,
    decode_node_event,
)

pytestmark = pytest.mark.tourlib


@pytest.mark.parametrize("wait", [False, True])
def test_requests_round_trip_with_explicit_wait(wait: bool) -> None:
    for request in (JoinRequest(("b:7001", "a:7001"), wait), DrainRequest(wait)):
        document = MsgPackSerializer.decode(MsgPackSerializer.encode(request))
        assert type(request).from_dict(document) == request


@pytest.mark.parametrize("wait", [None, 0, 1, "true", [], {}])
def test_requests_do_not_coerce_wait(wait: object) -> None:
    with pytest.raises(ValueError, match="boolean"):
        JoinRequest.from_dict({"seeds": None, "wait": wait})

    with pytest.raises(ValueError, match="boolean"):
        DrainRequest.from_dict({"wait": wait})


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (JoinRequest, {}),
        (JoinRequest, {"wait": True}),
        (JoinRequest, {"seeds": None}),
        (JoinRequest, {"seeds": [" "], "wait": True}),
        (JoinRequest, {"seeds": [1], "wait": False}),
        (JoinRequest, {"seeds": "seed", "wait": False}),
        (JoinRequest, {"seeds": None, "wait": False, "extra": 1}),
        (DrainRequest, {}),
        (DrainRequest, {"wait": True, "seeds": []}),
        (DrainRequest, None),
    ],
)
def test_requests_require_the_current_schema(
    model: type[JoinRequest | DrainRequest], data: object
) -> None:
    with pytest.raises(ValueError):
        model.from_dict(data)


def test_join_distinguishes_empty_and_unspecified_seeds() -> None:
    assert JoinRequest.from_dict({"seeds": None, "wait": False}) == JoinRequest()
    assert JoinRequest.from_dict({"seeds": [], "wait": False}) == JoinRequest(())


def test_join_reports_the_expected_fields_before_validating_wait() -> None:
    with pytest.raises(ValidationError) as exc:
        JoinRequest.from_dict({"wait": 1})

    assert str(exc.value) == "expected payload fields ('seeds', 'wait')"


@pytest.mark.parametrize(
    "event",
    [
        NodeAccepted("node-a"),
        NodeRejected("not ready"),
        NodeProgress(NodeStage.SYNC_IN),
        NodeProgress(NodeStage.SYNCED_IN, 1440),
        NodeProgress(NodeStage.SYNCED_OUT, 0),
        NodeTransfer("received", 4096, 65.5, 10.0),
        NodeCompleted("node-a"),
        NodeFailed("handoff failed"),
        NodeHeartbeat(),
    ],
)
def test_typed_event_round_trip_has_only_its_own_fields(
    event: NodeOperationEvent,
) -> None:
    document = MsgPackSerializer.decode(MsgPackSerializer.encode(event))
    assert decode_node_event(event.kind, document) == event
    assert "kind" not in document


def test_node_event_is_immutable() -> None:
    event = NodeAccepted("node-a")

    with pytest.raises(FrozenInstanceError):
        event.node_id = "node-b"  # type: ignore[misc]


@pytest.mark.parametrize(
    ("suffix", "data"),
    [
        ("accept", []),
        ("accept", {"message": "legacy admission"}),
        ("accept", {"node_id": ""}),
        ("accept", {"node_id": 12}),
        ("reject", {"message": "no", "extra": 1}),
        ("reject", {"message": ""}),
        ("failed", {"message": 42}),
        ("completed", {"value": "node-a"}),
        ("completed", {"node_id": "x" * 64}),
        ("progress", {"stage": "unknown", "bytes_transferred": None}),
        ("progress", {"stage": [], "bytes_transferred": None}),
        ("progress", {"label": "Phase", "value": "ready"}),
        ("progress", {"stage": "synced_in", "bytes_transferred": None}),
        ("progress", {"stage": "ready", "bytes_transferred": 1}),
        ("progress", {"stage": "synced_out", "bytes_transferred": True}),
        ("heartbeat", None),
        ("heartbeat", {"message": ""}),
        ("other", {}),
    ],
)
def test_node_event_rejects_unknown_or_legacy_payloads(
    suffix: str, data: object
) -> None:
    with pytest.raises(ValueError):
        decode_node_event(suffix, data)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("direction", "sideways"),
        ("bytes_transferred", True),
        ("bytes_transferred", -1),
        ("bytes_transferred", 1.5),
        ("elapsed_seconds", float("inf")),
        ("elapsed_seconds", float("nan")),
        ("elapsed_seconds", True),
        ("idle_seconds", -1),
        ("idle_seconds", "1"),
        ("idle_seconds", 66),
        ("extra", 0),
    ],
)
def test_transfer_rejects_invalid_counters(field: str, value: object) -> None:
    document = {
        "direction": "sent",
        "bytes_transferred": 4096,
        "elapsed_seconds": 65.5,
        "idle_seconds": 10.0,
        field: value,
    }

    with pytest.raises(ValueError):
        decode_node_event("transfer", document)
