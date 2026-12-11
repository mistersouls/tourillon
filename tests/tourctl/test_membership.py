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
from unittest.mock import MagicMock

import pytest

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

pytestmark = pytest.mark.tourctl

_TOKENS = ("0x0000000000000000800000000000000a", "0xffffffffffffffffffffffffffffffff")


@pytest.fixture
def membership(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=MembershipService)
    service.vnodes.return_value = VNodesPage(
        "observer",
        (
            VNodeEntry(_TOKENS[0], "node-a", 7, 0, 2),
            VNodeEntry(_TOKENS[1], "node-b", None, None, 0),
        ),
        4,
    )

    @asynccontextmanager
    async def connect(name: str, *, endpoint: str, bind: str, **_):
        assert (name, endpoint, bind) == ("membership", "peer", "node:7001")
        yield service

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return service


@pytest.mark.parametrize("as_json", [False, True])
def test_vnodes_show_all_32_hex_digits(
    membership: MagicMock, as_json: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    args = [
        "membership",
        "vnodes",
        "node:7001",
        "--limit",
        "2",
        "--cursor",
        "2",
    ]
    with pytest.raises(SystemExit) as exc:
        main([*args, "--json"] if as_json else args)

    assert exc.value.code == 0
    output = capsys.readouterr().out
    membership.vnodes.assert_awaited_once_with(VNodesRequest(2, 2))
    if as_json:
        assert [row["token"] for row in json.loads(output)["vnodes"]] == list(_TOKENS)
    else:
        assert [
            row.split()[0] for row in output.splitlines() if row.startswith("0x")
        ] == list(_TOKENS)
        assert "7–0 (wrap)" in output and "—" in output
        assert "2 tokens displayed · next cursor: 4" in output


@pytest.mark.parametrize(
    ("exc", "message"),
    [
        (ConnectionRefusedError(), "refused the vnode listing connection"),
        (
            RequestRejectedError("membership.vnodes", {"message": "offline"}),
            "rejected: offline",
        ),
    ],
)
def test_vnodes_report_peer_errors(
    membership: MagicMock, exc: Exception, message: str
) -> None:
    membership.vnodes.side_effect = exc
    with pytest.raises(SystemExit, match=message):
        main(["membership", "vnodes", "node:7001"])


def test_vnodes_require_address_before_connecting(
    membership: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["membership", "vnodes", "--json"])

    assert exc.value.code != 0
    assert "address" in capsys.readouterr().err.lower()
    membership.vnodes.assert_not_awaited()


def test_vnodes_reject_invalid_limit_before_connecting() -> None:
    with pytest.raises(SystemExit, match="Invalid vnode list options: limit"):
        main(["membership", "vnodes", "node:7001", "--limit", "0"])
