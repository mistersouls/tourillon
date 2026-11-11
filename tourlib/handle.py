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

from typing import Any, Protocol, Self

from tourlib import Serializer
from tourlib.envelope import Envelope, replay_envelope


class MalformedError(Exception):
    """Raised when a payload is malformed or cannot be parsed."""


class DictPayload(Protocol):
    def to_dict(self) -> dict[str, Any]:
        """Convert the payload to a dictionary representation."""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """Create a payload instance from a dictionary representation."""


class DictReplier:
    def __init__(self, serializer: Serializer, request: Envelope) -> None:
        self._serializer = serializer
        self._request = request

    def decode[T](self, model: type[T]) -> T:
        try:
            data = self._serializer.decode(self._request.payload)

            if not isinstance(data, dict):
                raise TypeError("payload must be a mapping")

            return model.from_dict(data)
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise MalformedError(
                f"malformed {self._request.kind} payload: {exc}"
            ) from exc

    def reply(self, kind: str, data: DictPayload) -> Envelope:
        """Create a reply envelope with the given payload."""
        return replay_envelope(
            kind=kind,
            request=self._request,
            payload=self._serializer.encode(data.to_dict()),
        )


def reply(
    serializer: Serializer, request: Envelope, kind: str, model: DictPayload
) -> Envelope:
    return Envelope(
        proto_version=request.proto_version,
        schema_id=request.schema_id,
        mode=request.mode,
        correlation_id=request.correlation_id,
        kind=kind,
        payload=serializer.encode(model.to_dict()),
    )
