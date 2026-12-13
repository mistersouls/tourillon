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
from tourctl.core.render import render_json, render_table
from tourlib.exceptions import EnvelopeError
from tourlib.models.members import NodeListPage, NodeListRequest

_ERROR_PROFILE = ErrorProfile(
    action_failed="Node list failed",
    tls_failed="TLS setup or handshake failed during node list",
    refused="Tourillon observer refused the node list connection",
    unreachable="Unable to reach the observer for node list",
    invalid_response="Tourillon observer returned an invalid node list response",
)


async def node_list(
    address: str,
    limit: int,
    cursor: str | None,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        request = NodeListRequest(limit, cursor)
    except ValueError as exc:
        raise_user_error(f"Invalid node list options: {exc}")

    try:
        async with peer_service("node", address, tourconf, context_name) as service:
            assert isinstance(service, NodeService)
            page = await service.list_members(request)
    except RequestRejectedError as exc:
        raise_user_error(f"Node list rejected: {exc}")
    except (OSError, ValueError, KeyError, UnknownServiceError, EnvelopeError) as exc:
        raise_user_error(handle_error(exc, context_name, _ERROR_PROFILE))

    return render_json(page.to_dict()) if as_json else render_members(page)


def render_members(page: NodeListPage) -> str:
    lines = [f"Members · observer: {page.observer}", ""]
    rows = [
        (
            member.node_id,
            member.address,
            member.phase,
            member.probe or "—",
            str(member.epoch),
        )
        for member in page.members
    ]

    if rows:
        lines.extend(render_table(("Node", "Address", "Phase", "Probe", "Epoch"), rows))
    else:
        lines.append("No members on this page.")

    unit = "member" if len(rows) == 1 else "members"
    summary = f"{len(rows)} {unit} displayed"

    if page.cursor is not None:
        summary += f" · next cursor: {page.cursor}"

    return "\n".join([*lines, "", summary])
