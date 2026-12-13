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

import asyncio
from pathlib import Path

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.bootstrap.terminal import progress_writer
from tourctl.core.error import ErrorProfile, handle_error, raise_user_error
from tourctl.core.node_operation import OperationOutput
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json, render_table
from tourlib.exceptions import EnvelopeError
from tourlib.models.members import (
    SyncReport,
    SyncRequest,
    validate_peer_address,
)
from tourlib.models.vnodes import VNodeEntry, VNodesPage, VNodesRequest

_SYNC_PROGRESS_INTERVAL = 5.0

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


async def sync_membership(
    address1: str,
    address2: str,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        validate_peer_address(address1)
        request = SyncRequest(address2)

        if address1 == address2:
            raise ValueError("two distinct peers are required")
    except ValueError as exc:
        raise_user_error(f"Invalid membership sync addresses: {exc}")

    submitted = False

    try:
        async with peer_service(
            "membership", address1, tourconf, context_name
        ) as service:
            assert isinstance(service, MembershipService)
            submitted = True
            report = await _sync_with_progress(
                service, request, address1, address2, as_json=as_json
            )
    except RequestRejectedError as exc:
        raise_user_error(f"Membership sync rejected by {address1}: {exc}")
    except (OSError, ValueError, KeyError, UnknownServiceError, EnvelopeError) as exc:
        reason = handle_error(exc, context_name)
        status = "incomplete" if submitted else "failed"
        detail = f"{reason}; exchange outcome unknown" if submitted else reason
        if as_json:
            raise_user_error(
                render_json(
                    {
                        "exchange": status,
                        "addresses": [address1, address2],
                        "verification": "unknown",
                        "error": detail,
                    }
                )
            )
        raise_user_error(
            f"Membership sync {status} · {address1} ↔ {address2}: {detail}"
        )

    text = [
        f"Membership sync · local: {report.local} ({address1}) · peer: {report.peer or 'unknown'} ({address2})",
        "",
        f"Exchange       {report.exchange}",
        f"Local updates  {report.local_updates} confirmed",
        f"Peer updates   {report.peer_updates} confirmed",
        f"Verification   {report.verification}"
        + (" at end of exchange" if report.exchange == "completed" else ""),
    ]

    if report.error:
        text.append(f"Reason         {report.error}")

    result = (
        render_json({**report.to_dict(), "addresses": [address1, address2]})
        if as_json
        else "\n".join(text)
    )

    if report.exchange != "completed":
        raise_user_error(result)

    return result


async def _sync_with_progress(
    service: MembershipService,
    request: SyncRequest,
    address1: str,
    address2: str,
    *,
    as_json: bool,
) -> SyncReport:
    if as_json:
        return await service.sync(request)

    loop = asyncio.get_running_loop()
    writer = progress_writer.get()
    label = f"{address1} ↔ {address2}"
    writer(OperationOutput(f"Membership sync · {label} · connecting"))
    task = asyncio.create_task(service.sync(request))
    started = loop.time()

    try:
        while not task.done():
            done, _ = await asyncio.wait((task,), timeout=_SYNC_PROGRESS_INTERVAL)

            if not done:
                elapsed = int(loop.time() - started)
                minutes, seconds = divmod(elapsed, 60)
                writer(
                    OperationOutput(
                        f"Membership sync · {label} · in progress · "
                        f"elapsed {minutes:02}:{seconds:02}",
                        live=True,
                    )
                )

        return await task
    except asyncio.CancelledError:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        raise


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
