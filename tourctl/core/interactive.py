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
import inspect
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any, Literal, NamedTuple

from tourclient import TourClient
from tourctl.core.error import PROBE_ERROR_PROFILE, handle_error
from tourctl.core.kv import use_kv_service

CHECK_INTERVAL = 1.0
HEARTBEAT_INTERVAL = 20.0
HEARTBEAT_TIMEOUT = 3.0
USER_IDLE_TIMEOUT = 15 * 60.0
RECONNECT_BACKOFF = (1.0, 2.0, 5.0, 10.0)
UNKNOWN_RESULT = "Result unknown: the request may have been applied."

logger = logging.getLogger("tourctl.interactive")


class SessionNotice(NamedTuple):
    kind: Literal["connected", "reconnected", "warning", "error"]
    text: str


class InteractiveClientSession:
    """Keep the client transport alive for the lifetime of an interactive shell."""

    def __init__(
        self,
        client: TourClient,
        output: Callable[[SessionNotice], None],
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        check_interval: float = CHECK_INTERVAL,
        heartbeat_interval: float = HEARTBEAT_INTERVAL,
        heartbeat_timeout: float = HEARTBEAT_TIMEOUT,
        user_idle_timeout: float = USER_IDLE_TIMEOUT,
        reconnect_backoff: tuple[float, ...] = RECONNECT_BACKOFF,
    ) -> None:
        self._client = client
        self._output = output
        self._clock = clock
        self._sleep = sleep
        self._check_interval = check_interval
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_timeout = heartbeat_timeout
        self._user_idle_timeout = user_idle_timeout
        self._reconnect_backoff = reconnect_backoff
        self._operation_lock = asyncio.Lock()
        self._last_user_activity = clock()
        self._next_retry = 0.0
        self._retry_index = 0
        self._node_id: str | None = None
        self._has_connected = False
        self._failure_reported = False
        self._monitor_task: asyncio.Task[None] | None = None
        self._stopping = False

    @property
    def context_name(self) -> str:
        return self._client.context_name or "default"

    async def start(self) -> None:
        async with self._operation_lock:
            await self._connect_and_ping()

        self._start_monitor()

    async def execute(
        self,
        command: Callable[..., Any],
        arguments: inspect.BoundArguments,
        command_name: str,
    ) -> str | None:
        self._last_user_activity = self._clock()
        self._start_monitor()

        async with self._operation_lock:
            if not await self._ensure_ready():
                self._output(
                    SessionNotice(
                        "error", "Command not sent: client connection unavailable."
                    )
                )
                return None

            try:
                with use_kv_service(self._client.kv):
                    result = command(*arguments.args, **arguments.kwargs)
                    if inspect.isawaitable(result):
                        result = await result

                return result if isinstance(result, str) else None
            except SystemExit as exc:
                self._output(SessionNotice("error", str(exc)))
                await self._recover_if_disconnected(command_name)
            except KeyboardInterrupt:
                await self._client.close()
                await self._recover_if_disconnected(command_name)
            except asyncio.CancelledError:
                await self._client.close()
                if command_name in {"put", "delete", "repair"}:
                    self._output(SessionNotice("warning", UNKNOWN_RESULT))

                raise

        return None

    async def stop(self) -> None:
        self._stopping = True
        task = self._monitor_task
        self._monitor_task = None
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

        await self._client.close()

    def _start_monitor(self) -> None:
        if self._stopping:
            return
        if self._monitor_task is None or self._monitor_task.done():
            self._monitor_task = asyncio.create_task(
                self._monitor(), name="tourctl-client-monitor"
            )

    async def _monitor(self) -> None:
        while not self._stopping:
            await self._sleep(self._check_interval)

            async with self._operation_lock:
                if self._stopping:
                    return

                if self._is_user_idle():
                    await self._client.close()
                    return

                if not self._client.is_connected:
                    if self._clock() >= self._next_retry:
                        await self._connect_and_ping()
                    continue

                if (
                    self._client.inactivity_duration >= self._heartbeat_interval
                    and not await self._ping()
                ):
                    await self._connect_and_ping()

    def _is_user_idle(self) -> bool:
        return self._clock() - self._last_user_activity >= self._user_idle_timeout

    async def _ensure_ready(self) -> bool:
        if self._client.is_connected:
            if self._client.inactivity_duration < self._heartbeat_interval:
                return True
            if await self._ping():
                return True
            return await self._connect_and_ping()

        if self._clock() < self._next_retry:
            return False

        return await self._connect_and_ping()

    async def _ping(self) -> bool:
        try:
            response = await self._client.probe.ping(timeout=self._heartbeat_timeout)
        except Exception as exc:
            logger.debug("Client heartbeat failed: %s", exc)
            await self._client.close()
            self._report_failure(exc)
            self._schedule_retry()
            return False

        self._record_connection(response.node_id, reconnected=False)
        return True

    async def _connect_and_ping(self) -> bool:
        try:
            response = await self._client.probe.ping(timeout=self._heartbeat_timeout)
        except Exception as exc:
            logger.debug("Client connection failed: %s", exc)
            await self._client.close()
            self._report_failure(exc)
            self._schedule_retry()
            return False

        self._record_connection(response.node_id, reconnected=True)
        return True

    def _record_connection(self, node_id: str, *, reconnected: bool) -> None:
        if not self._has_connected:
            self._output(SessionNotice("connected", node_id))
        elif reconnected or self._node_id != node_id:
            self._output(SessionNotice("reconnected", node_id))

        self._node_id = node_id
        self._has_connected = True
        self._retry_index = 0
        self._next_retry = 0.0
        self._failure_reported = False

    def _report_failure(self, exc: Exception) -> None:
        if self._failure_reported:
            return

        context_name = self._client.context_name
        message = handle_error(exc, context_name, PROBE_ERROR_PROFILE)
        self._output(SessionNotice("error", message))
        self._failure_reported = True

    def _schedule_retry(self) -> None:
        delay = self._reconnect_backoff[self._retry_index]
        self._retry_index = min(
            self._retry_index + 1,
            len(self._reconnect_backoff) - 1,
        )
        self._next_retry = self._clock() + delay

    async def _recover_if_disconnected(self, command_name: str) -> None:
        if self._client.is_connected:
            return

        if command_name in {"put", "delete", "repair"}:
            self._output(SessionNotice("warning", UNKNOWN_RESULT))

        if self._clock() < self._next_retry:
            return

        await self._connect_and_ping()
