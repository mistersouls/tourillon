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

from pathlib import Path

from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import ErrorProfile, handle_error, raise_user_error
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json
from tourlib.exceptions import EnvelopeError
from tourlib.models.node import NodeInfo

_ERROR_PROFILE = ErrorProfile(
    action_failed="Node info failed",
    tls_failed="TLS setup or handshake failed during node info",
    refused="Tourillon node refused the info connection",
    unreachable="Unable to reach the Tourillon node for info",
    invalid_response="Tourillon node returned an invalid info response",
)


async def node_info(
    address: str,
    *,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    try:
        async with peer_service("node", address, tourconf, context_name) as service:
            assert isinstance(service, NodeService)
            info = await service.info()
    except RequestRejectedError as exc:
        raise_user_error(f"Node info rejected: {exc}")
    except (OSError, ValueError, KeyError, UnknownServiceError, EnvelopeError) as exc:
        raise_user_error(handle_error(exc, context_name, _ERROR_PROFILE))

    return render_json(info.to_dict()) if as_json else render_info(info)


def render_info(info: NodeInfo) -> str:
    return "\n".join(
        [
            "Node info",
            f"  {'Node ID':<20}{info.node_id}",
            f"  {'Address':<20}{info.address}",
            f"  {'Phase':<20}{info.phase}",
            f"  {'Epoch':<20}{info.epoch}",
        ]
    )
