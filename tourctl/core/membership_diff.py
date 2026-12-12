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

import base64
import json
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from itertools import islice
from pathlib import Path

from tourclient import MembershipService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import handle_error, raise_user_error
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json, render_table
from tourlib.exceptions import EnvelopeError
from tourlib.helpers import parse_bind
from tourlib.models.members import MAX_MEMBER_PAGE
from tourlib.models.membership_view import MemberView, ViewPage, ViewRequest
from tourlib.validation import (
    model_fields,
    validate_bool,
    validate_node_id,
    validate_uint,
)

_FIELDS = ("member", "address", "phase", "epoch", "tokens")
type Pair = tuple[str, str]


@dataclass(frozen=True)
class _Cursor:
    addresses: Pair
    observers: Pair
    node_id: str
    field: str
    different: bool

    def encode(self) -> str:
        data = json.dumps(asdict(self), separators=(",", ":")).encode()
        return "v1." + base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")

    @classmethod
    def decode(cls, token: str, addresses: Pair) -> "_Cursor":
        version, _, value = token.partition(".")

        try:
            data = base64.b64decode(
                value + "=" * (-len(value) % 4), altchars=b"-_", validate=True
            )
            fields = model_fields(json.loads(data), cls)
            observers = fields["observers"]
            if (
                version != "v1"
                or not isinstance(observers, list)
                or len(observers) != 2
            ):
                raise ValueError

            for observer in observers:
                validate_node_id(observer, "observer")

            validate_node_id(fields["node_id"], "node_id")
            validate_bool(fields["different"], "different")

            if fields["field"] not in _FIELDS:
                raise ValueError
        except (ValueError, TypeError, RecursionError) as exc:
            raise ValueError("cursor is malformed") from exc

        if fields["addresses"] != list(addresses):
            raise ValueError(
                "cursor does not match the two peer addresses in this order"
            )

        return cls(
            addresses,
            (observers[0], observers[1]),
            fields["node_id"],
            fields["field"],
            fields["different"],
        )


@dataclass(frozen=True)
class _Difference:
    node_id: str
    field: str
    left: str | int
    right: str | int


def _member_differences(
    node_id: str, left: MemberView | None, right: MemberView | None
) -> Iterator[_Difference]:
    if left is None or right is None:
        yield _Difference(
            node_id,
            "member",
            "present" if left else "absent",
            "present" if right else "absent",
        )
        return

    for field in ("address", "phase", "epoch"):
        a, b = getattr(left, field), getattr(right, field)

        if a != b:
            yield _Difference(node_id, field, a, b)

    if left.token_digest != right.token_digest:
        yield _Difference(
            node_id,
            "tokens",
            f"sha256:{left.token_digest.hex()}",
            f"sha256:{right.token_digest.hex()}",
        )


def _differences(
    left: ViewPage, right: ViewPage, stop: str | None, cursor: _Cursor | None
) -> Iterator[_Difference]:
    a = {m.node_id: m for m in left.members}
    b = {m.node_id: m for m in right.members}

    for node_id in sorted(a.keys() | b.keys()):
        # An omitted ID in either view is unknown, not absent.
        if stop is not None and node_id >= stop:
            break

        first = (
            _FIELDS.index(cursor.field) if cursor and node_id == cursor.node_id else 0
        )

        for row in _member_differences(node_id, a.get(node_id), b.get(node_id)):
            if _FIELDS.index(row.field) >= first:
                yield row


@dataclass(frozen=True)
class _DiffPage:
    addresses: Pair
    observers: Pair
    differences: tuple[_Difference, ...]
    status: str
    cursor: str | None

    def render(self) -> str:
        left, right = self.observers
        rows = [
            (r.node_id, r.field, str(r.left), str(r.right)) for r in self.differences
        ]
        body = (
            render_table(("Node", "Field", f"{left} view", f"{right} view"), rows)
            if rows
            else ["No differences on this page."]
        )
        unit = "difference" if len(rows) == 1 else "differences"
        summary = f"{len(rows)} {unit} displayed · {self.status}"

        if self.cursor is not None:
            summary += f" · next cursor: {self.cursor}"

        return "\n".join(
            [f"Membership diff · {left} ↔ {right}", "", *body, "", summary]
        )


def _compare(
    addresses: Pair, left: ViewPage, right: ViewPage, limit: int, cursor: _Cursor | None
) -> _DiffPage:
    observers = (left.observer, right.observer)
    stop = min(
        (n for n in (left.next_id, right.next_id) if n is not None), default=None
    )
    rows = _differences(left, right, stop, cursor)
    displayed = tuple(islice(rows, limit))
    different = bool(displayed or (cursor and cursor.different))
    next_row = next(rows, None)

    if next_row is not None:
        stop, field = next_row.node_id, next_row.field
    else:
        field = "member"

    resume = (
        _Cursor(addresses, observers, stop, field, different).encode()
        if stop is not None
        else None
    )
    status = "different" if different else ("pending" if resume else "match")

    return _DiffPage(addresses, observers, displayed, status, resume)


async def _read_view(
    address: str,
    request: ViewRequest,
    observer: str | None,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> ViewPage:
    try:
        async with peer_service(
            "membership", address, tourconf, context_name
        ) as service:
            assert isinstance(service, MembershipService)
            page = await service.view(request)

        if observer is None or page.observer == observer:
            return page

        reason = f"observer changed from {observer} to {page.observer}; restart without a cursor"
    except RequestRejectedError as exc:
        reason = f"Membership view rejected: {exc}"
    except (OSError, ValueError, KeyError, UnknownServiceError, EnvelopeError) as exc:
        reason = handle_error(exc, context_name)

    if as_json:
        raise_user_error(
            render_json(
                {
                    "status": "incomplete",
                    "address": address,
                    "error": reason,
                    "differences": [],
                }
            )
        )

    raise_user_error(f"Membership diff incomplete: {address}: {reason}")


async def membership_diff(
    address1: str,
    address2: str,
    limit: int,
    cursor: str | None,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    addresses = (address1, address2)

    try:
        for address in addresses:
            host, port = parse_bind(address)
            if not port or any(c.isspace() or c in "/\\" for c in host):
                raise ValueError(f"invalid peer address: {address}")

        if validate_uint(limit, "limit", 1) > MAX_MEMBER_PAGE:
            raise ValueError(f"limit must be <= {MAX_MEMBER_PAGE}")

        resume = _Cursor.decode(cursor, addresses) if cursor is not None else None
    except ValueError as exc:
        raise_user_error(f"Invalid membership diff options: {exc}")

    request = ViewRequest(resume.node_id if resume else None, MAX_MEMBER_PAGE)

    # Interactive sessions switch connections on address change. Finish each read
    # before opening the other peer, retaining only the decoded local page.
    left = await _read_view(
        address1,
        request,
        resume.observers[0] if resume else None,
        as_json=as_json,
        tourconf=tourconf,
        context_name=context_name,
    )
    right = await _read_view(
        address2,
        request,
        resume.observers[1] if resume else None,
        as_json=as_json,
        tourconf=tourconf,
        context_name=context_name,
    )
    page = _compare(addresses, left, right, limit, resume)

    return render_json(asdict(page)) if as_json else page.render()
