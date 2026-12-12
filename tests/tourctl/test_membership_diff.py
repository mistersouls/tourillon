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

import json
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import MagicMock

import pytest

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourctl.core.membership_diff import membership_diff
from tourlib.exceptions import ResponseTimeoutError
from tourlib.models.members import MAX_MEMBER_PAGE
from tourlib.models.membership_view import MemberView, ViewPage, ViewRequest

pytestmark = pytest.mark.tourctl

_ADDRESSES = ("left:7001", "right:8001")


@pytest.fixture
def peers(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, MagicMock]:
    services = {address: MagicMock(spec=MembershipService) for address in _ADDRESSES}
    active = None

    @asynccontextmanager
    async def connect(name: str, *, endpoint: str, bind: str, **_):
        nonlocal active
        assert name == "membership" and endpoint == "peer" and active is None
        active = bind
        try:
            yield services[bind]
        finally:
            active = None

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return services[_ADDRESSES[0]], services[_ADDRESSES[1]]


def _member(node_id: str) -> MemberView:
    return MemberView(node_id, f"{node_id}:7001", "READY", 1, bytes(32))


def _serve(service: MagicMock, observer: str, members: list[MemberView]) -> None:
    def read(request: ViewRequest) -> ViewPage:
        rows = sorted(
            (m for m in members if request.start is None or m.node_id >= request.start),
            key=lambda m: m.node_id,
        )
        next_id = rows[request.limit].node_id if len(rows) > request.limit else None
        return ViewPage(observer, tuple(rows[: request.limit]), next_id)

    service.view.side_effect = read


async def _json(limit: int, cursor: str | None = None) -> dict:
    result = await membership_diff(
        *_ADDRESSES, limit, cursor, as_json=True, tourconf=None, context_name=None
    )
    return json.loads(result)


async def test_resume_between_fields_without_losing_or_repeating_a_difference(
    peers: tuple[MagicMock, MagicMock],
) -> None:
    a = _member("a")
    other = replace(
        a, address="new:7001", phase="DRAINING", epoch=2, token_digest=b"x" * 32
    )
    _serve(peers[0], "node-1", [a, _member("b")])
    _serve(peers[1], "node-2", [other, _member("c")])
    rows = []
    cursor = None

    for limit in (1, 2, 1, 2):
        page = await _json(limit, cursor)
        assert page["addresses"] == list(_ADDRESSES)
        assert page["observers"] == ["node-1", "node-2"]
        assert page["status"] == "different"
        assert len(page["differences"]) == limit
        rows.extend(page["differences"])
        cursor = page["cursor"]

    assert cursor is None
    assert [(r["node_id"], r["field"], r["left"], r["right"]) for r in rows] == [
        ("a", "address", "a:7001", "new:7001"),
        ("a", "phase", "READY", "DRAINING"),
        ("a", "epoch", 1, 2),
        ("a", "tokens", "sha256:" + bytes(32).hex(), "sha256:" + (b"x" * 32).hex()),
        ("b", "member", "present", "absent"),
        ("c", "member", "absent", "present"),
    ]


@pytest.mark.parametrize("extra", [True, False])
async def test_scan_frontier_does_not_invent_absences_or_forget_earlier_differences(
    peers: tuple[MagicMock, MagicMock], extra: bool
) -> None:
    common = [_member(f"n{i:03}") for i in range(MAX_MEMBER_PAGE + 2)]
    _serve(peers[0], "x", common)
    _serve(peers[1], "y", ([_member("extra")] if extra else []) + common)

    first = await _json(1)
    assert first["cursor"] is not None
    assert first["status"] == ("different" if extra else "pending")
    assert [r["node_id"] for r in first["differences"]] == (["extra"] if extra else [])
    for peer in peers:
        peer.view.assert_awaited_once_with(ViewRequest(None, MAX_MEMBER_PAGE))

    last = await _json(1, first["cursor"])
    assert last["differences"] == [] and last["cursor"] is None
    assert last["status"] == ("different" if extra else "match")


async def test_resume_requires_same_addresses_and_observers(
    peers: tuple[MagicMock, MagicMock],
) -> None:
    _serve(peers[0], "a", [_member("one"), _member("two")])
    _serve(peers[1], "b", [])
    first = await _json(1)

    with pytest.raises(SystemExit, match="two peer addresses"):
        await membership_diff(
            *reversed(_ADDRESSES),
            1,
            first["cursor"],
            as_json=False,
            tourconf=None,
            context_name=None,
        )
    for peer in peers:
        assert peer.view.await_count == 1

    _serve(peers[1], "replacement", [])
    with pytest.raises(SystemExit) as exc:
        await _json(1, first["cursor"])
    error = json.loads(str(exc.value))
    assert error["status"] == "incomplete" and "observer changed" in error["error"]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["node-a", "node-b"], "invalid endpoint format"),
        (["left:7001", "node-b"], "invalid endpoint format"),
        (["left:7001", "right:65536"], "invalid endpoint port"),
        (["left:7001", " :10"], "invalid peer address"),
        ([*_ADDRESSES, "--cursor", "v1.💥"], "cursor is malformed"),
        ([*_ADDRESSES, "--limit", "129"], "limit"),
        ([*_ADDRESSES, "--limit", "0"], "limit"),
    ],
)
def test_invalid_diff_options_are_rejected_before_io(
    monkeypatch: pytest.MonkeyPatch, args: list[str], message: str
) -> None:
    connect = MagicMock()
    monkeypatch.setattr("tourctl.core.peer.client", connect)

    with pytest.raises(SystemExit, match=message):
        main(["membership", "diff", *args])
    connect.assert_not_called()


@pytest.mark.parametrize("args", [[], ["left:7001"]])
def test_both_addresses_are_required(
    args: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["membership", "diff", *args])
    assert exc.value.code != 0
    assert "address" in capsys.readouterr().err.lower()


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(),
        ResponseTimeoutError(),
        RequestRejectedError("membership.view", {"message": "offline"}),
    ],
)
async def test_unavailable_second_peer_is_incomplete_not_absent(
    peers: tuple[MagicMock, MagicMock], error: Exception
) -> None:
    _serve(peers[0], "x", [_member("only")])
    peers[1].view.side_effect = error

    with pytest.raises(SystemExit) as exc:
        await _json(1)
    result = json.loads(str(exc.value))
    assert result["status"] == "incomplete" and result["address"] == _ADDRESSES[1]
    assert result["error"] and result["differences"] == []


def test_one_shot_diff_labels_views_in_argument_order(
    peers: tuple[MagicMock, MagicMock], capsys: pytest.CaptureFixture[str]
) -> None:
    _serve(peers[0], "node-x", [])
    _serve(peers[1], "node-y", [_member("c")])
    with pytest.raises(SystemExit) as exc:
        main(["membership", "diff", *_ADDRESSES])
    assert exc.value.code == 0
    title, _, header, row, _, summary = capsys.readouterr().out.strip().splitlines()
    assert title == "Membership diff · node-x ↔ node-y"
    assert header.split() == ["Node", "Field", "node-x", "view", "node-y", "view"]
    assert row.split() == ["c", "member", "absent", "present"]
    assert summary == "1 difference displayed · different"
