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
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Literal

from tourclient import AeService, MembershipService, StatusService, TourClient, client
from tourclient.core.services.node import NodeService
from tourclient.exception import UnknownServiceError
from tourlib.exceptions import EnvelopeError


class PeerSession:
    """One lazily opened direct peer connection, independent of the KV endpoint."""

    def __init__(self, tourconf: str | None, context: str) -> None:
        self._tourconf = tourconf
        self._context = context
        self._stack = AsyncExitStack()
        self._peer: TourClient | None = None
        self._address: str | None = None

    async def open(self, address: str) -> TourClient:
        if self._peer and self._address == address and self._peer.is_connected:
            return self._peer

        await self.close()
        peer = await self._stack.enter_async_context(
            client(
                endpoint="peer",
                bind=address,
                tourconf=self._tourconf,
                context_name=self._context,
            )
        )

        if not isinstance(peer, TourClient):
            await self.close()
            raise UnknownServiceError("Expected a peer client session.")

        self._address, self._peer = address, peer
        return peer

    async def close(self) -> None:
        self._peer = self._address = None
        await self._stack.aclose()


_ACTIVE_PEER: ContextVar[PeerSession | None] = ContextVar("tourctl_peer", default=None)


@asynccontextmanager
async def peer_session(tourconf: str | None, context: str) -> AsyncIterator[None]:
    session = PeerSession(tourconf, context)
    token = _ACTIVE_PEER.set(session)

    try:
        yield
    finally:
        _ACTIVE_PEER.reset(token)
        await session.close()


def status_command(address: str) -> str:
    prefix = "/node" if _ACTIVE_PEER.get() else "tourctl node"
    return f"{prefix} status {address}"


@asynccontextmanager
async def peer_service(
    name: Literal["node", "status", "ae", "membership"],
    address: str,
    tourconf: str | Path | None,
    context_name: str | None,
) -> AsyncIterator[NodeService | StatusService | AeService | MembershipService]:
    if not address.strip():
        raise ValueError("A peer address is required.")

    session = _ACTIVE_PEER.get()

    async with AsyncExitStack() as stack:
        if session is None:
            service = await stack.enter_async_context(
                client(
                    name,
                    endpoint="peer",
                    bind=address,
                    tourconf=tourconf,
                    context_name=context_name,
                )
            )
        else:
            peer = await session.open(address)
            service = getattr(peer, name)

        expected = {
            "node": NodeService,
            "status": StatusService,
            "ae": AeService,
            "membership": MembershipService,
        }[name]
        if not isinstance(service, expected):
            raise UnknownServiceError(f"Unknown service: {name}")

        try:
            yield service
        except (asyncio.CancelledError, KeyboardInterrupt, OSError, EnvelopeError):
            if session is not None:
                await session.close()
            raise
