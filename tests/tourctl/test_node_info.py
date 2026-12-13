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
from unittest.mock import AsyncMock, MagicMock

import pytest

from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourlib.models.node import NodeInfo

pytestmark = pytest.mark.tourctl
ADDRESS = "127.0.0.1:8001"
INFO = NodeInfo("node-2", ADDRESS, "READY", 2)


@pytest.fixture
def node_info_service(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=NodeService)
    service.info = AsyncMock(return_value=INFO)

    @asynccontextmanager
    async def connect(name: str, **settings):
        assert name == "node"
        assert settings["endpoint"] == "peer" and settings["bind"] == ADDRESS
        yield service

    monkeypatch.setattr("tourctl.core.peer.client", connect)
    return service


def test_node_info_displays_identity_and_phase(
    node_info_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "info", ADDRESS])

    assert exc.value.code == 0
    assert capsys.readouterr().out == (
        "Node info\n"
        "  Node ID             node-2\n"
        "  Address             127.0.0.1:8001\n"
        "  Phase               READY\n"
        "  Epoch               2\n"
    )
    node_info_service.info.assert_awaited_once_with()


def test_node_info_json_returns_the_same_fields(
    node_info_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["node", "info", ADDRESS, "--json"])

    assert exc.value.code == 0
    assert json.loads(capsys.readouterr().out) == INFO.to_dict()


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (
            RequestRejectedError("node.info", {"message": "not ready"}),
            "Node info rejected:",
        ),
        (
            ConnectionRefusedError("refused"),
            "Tourillon node refused the info connection: refused",
        ),
    ],
)
def test_node_info_surfaces_rejection_and_connectivity_errors(
    node_info_service: MagicMock, error: Exception, message: str
) -> None:
    node_info_service.info.side_effect = error

    with pytest.raises(SystemExit) as exc:
        main(["node", "info", ADDRESS])

    assert str(exc.value.code).startswith(message)
