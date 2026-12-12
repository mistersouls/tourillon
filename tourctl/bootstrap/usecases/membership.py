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

from cyclopts import App

from tourctl.bootstrap.usecases.common import GlobalOptions
from tourctl.core.membership import list_vnodes, sync_membership
from tourctl.core.membership_diff import membership_diff

membership_app = App(name="membership", help="Inspect or synchronize peer membership.")


@membership_app.command(name="sync")
async def sync(
    address1: str,
    address2: str,
    *,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Exchange membership updates in both directions, without copying replica data.

    :param address1: Peer address (host:port) of the node that initiates the exchange.
    :param address2: Peer address (host:port) it must contact.
    :param json: Print the structured exchange report.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await sync_membership(
        address1,
        address2,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@membership_app.command(name="diff")
async def diff(
    address1: str,
    address2: str,
    *,
    limit: int = 20,
    cursor: str | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Compare two observers' propagated membership fields, without synchronizing.

    :param address1: First observer's peer address (host:port).
    :param address2: Second observer's peer address (host:port).
    :param limit: Maximum number of differences to display (1–128).
    :param cursor: Resume the previous page for the same two addresses, in order.
    :param json: Print the structured page instead of text.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await membership_diff(
        address1,
        address2,
        limit,
        cursor,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@membership_app.command(name="vnodes")
async def vnodes(
    address: str,
    *,
    limit: int = 20,
    cursor: int | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """List virtual nodes in ascending token order.

    :param address: Peer address of the observer whose ring to list.
    :param limit: Maximum number of tokens to display (1–128).
    :param cursor: Resume at the cursor returned by the previous page.
    :param json: Print the structured page instead of text.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await list_vnodes(
        address,
        limit,
        cursor,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )
