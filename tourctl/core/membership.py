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

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import ErrorProfile, handle_error, raise_user_error
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json, render_table
from tourlib.exceptions import EnvelopeError
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

_ERROR_PROFILE = ErrorProfile(
    action_failed="VNode listing failed",
    tls_failed="TLS setup or handshake failed during vnode listing",
    refused="Tourillon observer refused the vnode listing connection",
    unreachable="Unable to reach the observer for vnode listing",
    invalid_response="Tourillon observer returned an invalid vnode page",
)


async def list_vnodes(
    address: str,
    limit: int,
    cursor: int | None,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        request = VNodesRequest(limit, cursor)
    except ValueError as exc:
        raise_user_error(f"Invalid vnode list options: {exc}")

    try:
        async with peer_service(
            "membership", address, tourconf, context_name
        ) as service:
            assert isinstance(service, MembershipService)
            page = await service.vnodes(request)
    except RequestRejectedError as exc:
        raise_user_error(f"VNode listing rejected: {exc}")
    except (OSError, ValueError, KeyError, UnknownServiceError, EnvelopeError) as exc:
        raise_user_error(handle_error(exc, context_name, _ERROR_PROFILE))

    return render_json(page.to_dict()) if as_json else render_vnodes(page)


def _pid_range(entry: VNodeEntry) -> str:
    if entry.first_pid is None or entry.last_pid is None:
        return "—"

    wrap = " (wrap)" if entry.first_pid > entry.last_pid else ""
    return f"{entry.first_pid}–{entry.last_pid}{wrap}"


def render_vnodes(page: VNodesPage) -> str:
    rows = [
        (vnode.token, vnode.node_id, _pid_range(vnode), f"{vnode.partitions:,}")
        for vnode in page.vnodes
    ]
    body = (
        render_table(("Token", "Node", "Primary PID range", "Partitions"), rows)
        if rows
        else ["No tokens on this page."]
    )
    unit = "token" if len(rows) == 1 else "tokens"
    summary = f"{len(rows)} {unit} displayed"

    if page.cursor is not None:
        summary += f" · next cursor: {page.cursor}"

    return "\n".join([f"Ring · observer: {page.observer}", "", *body, "", summary])
