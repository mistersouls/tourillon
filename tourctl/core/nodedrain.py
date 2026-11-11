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

from tourclient import client
from tourclient.core.services.node import NodeService
from tourclient.exception import UnknownServiceError
from tourctl.core.error import NODE_DRAIN_ERROR_PROFILE, handle_error
from tourlib.exceptions import EnvelopeError


async def drain(
    address: str, *, tourconf: str | Path | None, context_name: str | None
) -> str:
    try:
        async with client(
            "node",
            endpoint="peer",
            bind=address,
            tourconf=tourconf,
            context_name=context_name,
        ) as service:
            if not isinstance(service, NodeService):
                raise UnknownServiceError("Unknown service: node")
            response = await service.drain()
    except (
        OSError,
        KeyError,
        ValueError,
        EnvelopeError,
        UnknownServiceError,
    ) as exc:
        raise SystemExit(
            handle_error(exc, context_name, NODE_DRAIN_ERROR_PROFILE)
        ) from None

    if not response.success:
        raise SystemExit(response.message)
    return response.message
