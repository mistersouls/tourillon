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

from dataclasses import asdict
from pathlib import Path
from typing import Literal

from tourclient import ProbeService, client
from tourclient.exception import UnknownServiceError
from tourctl.core.error import PROBE_ERROR_PROFILE, handle_error, raise_user_error
from tourctl.core.render import render_json


async def _run_probe_ping(
    endpoint: Literal["client", "peer"],
    *,
    tourconf: str | Path | None,
    context_name: str | None,
):
    async with client(
        "probe",
        endpoint=endpoint,
        tourconf=tourconf,
        context_name=context_name,
    ) as probe_service:
        if not isinstance(probe_service, ProbeService):
            raise UnknownServiceError("Unknown service: probe")
        return await probe_service.ping()


async def ping_probe(
    endpoint: Literal["client", "peer"],
    *,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    """Run a probe.ping request through tourclient and return a JSON document."""
    try:
        probe_pong = await _run_probe_ping(
            endpoint=endpoint,
            tourconf=tourconf,
            context_name=context_name,
        )
    except Exception as exc:
        raise_user_error(handle_error(exc, context_name, PROBE_ERROR_PROFILE))

    return render_json(asdict(probe_pong))
