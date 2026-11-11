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

from types import SimpleNamespace

import pytest

import tourillon.bootstrap.handlers.ae as handlers
from tests.helpers import make_envelope
from tourillon.core.exceptions import AntiEntropyRejectError
from tourillon.core.models.ae import (
    BucketsRequest,
    FetchRequest,
    KeysRequest,
    PushRequest,
    RangeRequest,
    RootsRequest,
    Scope,
)
from tourillon.core.models.storageschema import Key, Pid, Record, Tag, TagKind, Value
from tourillon.core.storage.cell import DigestCell
from tourlib.adapter import MsgPackSerializer
from tourlib.models.ts import HLCTimestamp
from tourlib.models.version import Address

pytestmark = pytest.mark.tourillon


def _requests():
    scope = Scope((1,), bytes(16), 2)
    start = Key(Pid(1), Address(b"ns", b"a"), HLCTimestamp(1, 0, "node"))
    stop = Key(Pid(1), Address(b"ns", b"b"), HLCTimestamp(2, 0, "node"))
    record = Record(start, Tag(TagKind.LIVE), Value(b"value", 1))
    return {
        "roots": RootsRequest(scope, (DigestCell().to_bytes(),)),
        "buckets": BucketsRequest(scope, None, 2),
        "range": RangeRequest(scope, start, stop),
        "keys": KeysRequest(scope, start, stop, 2),
        "fetch": FetchRequest(scope, (start,), 100),
        "push": PushRequest(scope, (record,)),
    }


class _Service:
    def __init__(self, reject: bool) -> None:
        self.reject = reject

    def __getattr__(self, name):
        async def call(request):
            if self.reject:
                raise AntiEntropyRejectError(AntiEntropyRejectError.NOT_READY)
            return SimpleNamespace(to_dict=lambda: {"accepted": name})

        return call


@pytest.mark.parametrize("operation", tuple(_requests()))
@pytest.mark.parametrize("outcome", ["accept", "reject", "malformed"])
async def test_ae_handler_always_replies_with_matching_envelope(
    monkeypatch: pytest.MonkeyPatch, operation: str, outcome: str
) -> None:
    serializer = MsgPackSerializer()
    manager = SimpleNamespace(serializer=serializer, ae=_Service(outcome == "reject"))
    monkeypatch.setattr(handlers, "get_manager", lambda: manager)
    payload = {} if outcome == "malformed" else _requests()[operation].to_dict()
    request = make_envelope(kind=f"ae.{operation}", payload=serializer.encode(payload))
    handler = handlers.range_ if operation == "range" else getattr(handlers, operation)

    responses = [response async for response in handler(request)]

    assert len(responses) == 1
    expected = "accept" if outcome == "accept" else "reject"
    assert responses[0].kind == f"ae.{operation}.{expected}"
    assert responses[0].correlation_id == request.correlation_id
    document = serializer.decode(responses[0].payload)
    if outcome == "malformed":
        assert document["code"] == AntiEntropyRejectError.INVALID
    elif outcome == "reject":
        assert document["code"] == AntiEntropyRejectError.NOT_READY
    else:
        assert document == {"accepted": operation}


@pytest.mark.parametrize("invalid", ["other_start", "other_stop", "equal", "reversed"])
async def test_ae_range_rejects_bounds_outside_scope(
    monkeypatch: pytest.MonkeyPatch, invalid: str
) -> None:
    serializer = MsgPackSerializer()
    manager = SimpleNamespace(serializer=serializer, ae=_Service(False))
    monkeypatch.setattr(handlers, "get_manager", lambda: manager)
    original = _requests()["range"]
    data = original.to_dict()
    foreign = Key(Pid(2), original.start.address, original.start.ts).to_tag_bytes()
    if invalid == "other_start":
        data["start"] = foreign
    elif invalid == "other_stop":
        data["stop"] = foreign
    elif invalid == "equal":
        data["stop"] = data["start"]
    else:
        data["start"], data["stop"] = data["stop"], data["start"]
    request = make_envelope(kind="ae.range", payload=serializer.encode(data))

    responses = [response async for response in handlers.range_(request)]
    assert len(responses) == 1
    assert responses[0].kind == "ae.range.reject"
    assert (
        serializer.decode(responses[0].payload)["code"]
        == AntiEntropyRejectError.INVALID
    )
