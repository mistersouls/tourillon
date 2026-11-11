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

"""Shared exception types for the Tourillon protocol."""


class EnvelopeError(Exception):
    """Base class for all envelope-related errors."""


class ProtocolError(EnvelopeError):
    """Raised when an incoming message violates the envelope protocol.

    This covers malformed frames, invalid field values encountered on the
    wire, and truncated streams — i.e., anything that indicates the remote
    peer is not speaking the expected protocol.
    """


class ResponseError(EnvelopeError):
    """Raised when a valid envelope carries an unexpected response semantic."""


class ResponseTimeoutError(EnvelopeError):
    """Raised when a request times out waiting for a response."""


class ValidationError(ValueError):
    """Raised when a configuration or document fails structural validation."""


class UnknownContextError(KeyError):
    """Raised when a requested client context does not exist."""
