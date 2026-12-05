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

from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Annotated

from cyclopts import App, Parameter

from tourctl.bootstrap.terminal import progress_writer
from tourctl.bootstrap.usecases.common import GlobalOptions
from tourctl.core import node_status
from tourctl.core.node_operation import OperationOutput, node_operation

node_app = App(name="node", help="Node lifecycle and inspection commands.")


@node_app.command(name="status")
async def node_status_command(
    address: str,
    *,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Report the state of one node over the peer endpoint.

    :param address: Peer address of the node to report on.
    :param json: Print the structured report instead of text.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await node_status(
        address=address,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@node_app.command(name="join")
async def node_join(
    address: str,
    *,
    seeds: Annotated[set[str] | None, Parameter(consume_multiple=True)] = None,
    wait: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Request a join on the target peer.

    :param address: Peer address of the joining node.
    :param seeds: Seed peer addresses; defaults to the node's configured seeds.
    :param wait: Follow observed progress until the operation finishes.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await _result(
        node_operation(
            "join",
            address,
            wait=wait,
            seeds=seeds,
            tourconf=opts.tourconf,
            context_name=opts.context,
        )
    )


@node_app.command(name="drain")
async def node_drain(
    address: str,
    *,
    wait: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Request a drain on the target peer.

    :param address: Peer address of the node to drain.
    :param wait: Follow observed progress until the operation finishes.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    return await _result(
        node_operation(
            "drain",
            address,
            wait=wait,
            tourconf=opts.tourconf,
            context_name=opts.context,
        )
    )


async def _result(updates: AsyncGenerator[OperationOutput]) -> str:
    async with aclosing(updates):
        async for update in updates:
            if update.final:
                return update.text

            progress_writer.get()(update)

    raise SystemExit("Operation ended without a result.")
