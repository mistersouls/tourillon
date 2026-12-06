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
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

from tourclient import AeService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import ErrorProfile, handle_error, raise_user_error
from tourctl.core.node_operation import OperationOutput
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json
from tourlib.exceptions import EnvelopeError, ResponseError
from tourlib.models.ae import (
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
)

PARTITIONS_ERROR_PROFILE = ErrorProfile(
    action_failed="AE partition diagnostics failed",
    tls_failed="TLS setup or handshake failed during AE partition diagnostics",
    refused="Tourillon observer refused the AE diagnostics connection",
    unreachable="Unable to reach the AE observer",
    invalid_response="Tourillon observer returned invalid partition diagnostics",
)
PARTITION_SCAN_TIMEOUT = 60.0

type ProgressWriter = Callable[[OperationOutput], None]


def _ignore_progress(_update: OperationOutput) -> None:
    pass


async def inspect_partitions(
    address: str,
    request: PartitionsRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
    progress: ProgressWriter | None = None,
) -> str:
    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            page, budget_exhausted = await _inspect_pages(
                service, request, progress or _ignore_progress
            )
    except RequestRejectedError as exc:
        raise_user_error(f"AE partition diagnostics rejected: {exc}")
    except (
        asyncio.CancelledError,
        KeyboardInterrupt,
    ):
        raise
    except (
        OSError,
        TimeoutError,
        ValueError,
        EnvelopeError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, PARTITIONS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_page(page, budget_exhausted=budget_exhausted))

    return render_page(page, budget_exhausted=budget_exhausted)


async def inspect_partition(
    address: str,
    request: PartitionRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            detail = await service.partition(request)
    except RequestRejectedError as exc:
        raise_user_error(f"AE partition diagnostics rejected: {exc}")
    except (
        asyncio.CancelledError,
        KeyboardInterrupt,
    ):
        raise
    except (
        OSError,
        TimeoutError,
        ValueError,
        EnvelopeError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, PARTITIONS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_detail(detail))

    return render_partition(detail)


async def _inspect_pages(
    service: AeService, request: PartitionsRequest, progress: ProgressWriter
) -> tuple[PartitionsPage, bool]:
    partitions: list[PartitionRoots] = []
    observer: str | None = None
    cursor = request.cursor
    scanned = 0
    incomplete = False
    partition_count = 0
    budget = asyncio.timeout(PARTITION_SCAN_TIMEOUT)
    budget_exhausted = False

    try:
        async with budget:
            while len(partitions) < request.limit:
                page_request = replace(
                    request,
                    limit=request.limit - len(partitions),
                    cursor=cursor,
                )
                page = await service.partitions(page_request)
                observer = _validate_page(page, page_request, cursor, observer)
                partitions.extend(page.partitions)
                scanned += page.scanned
                incomplete |= page.incomplete
                partition_count = page.partition_count
                cursor = page.cursor
                progress(_scan_progress(request, partition_count, scanned, partitions))

                if cursor is None:
                    break
    except TimeoutError:
        if not budget.expired() or observer is None:
            raise

        budget_exhausted = True

    if observer is None:
        raise ResponseError("partition scan completed without an observer page")

    return (
        PartitionsPage(
            observer,
            tuple(partitions),
            cursor,
            scanned,
            incomplete,
            partition_count,
        ),
        budget_exhausted,
    )


def _scan_progress(
    request: PartitionsRequest,
    partition_count: int,
    scanned: int,
    partitions: list[PartitionRoots],
) -> OperationOutput:
    first = 0 if request.first is None else request.first
    if request.cursor is not None:
        first = max(first, request.cursor + 1)

    last = partition_count - 1 if request.last is None else request.last
    total = max(last - first + 1, scanned)

    return OperationOutput(
        f"Partition scan · {scanned:,} / {total:,} scanned · "
        f"{len(partitions)} / {request.limit} found",
        live=True,
        live_only=True,
    )


def _validate_page(
    page: PartitionsPage,
    request: PartitionsRequest,
    previous_cursor: int | None,
    observer: str | None,
) -> str:
    if observer is not None and observer != page.observer:
        raise ResponseError("partition observer changed while fetching pages")

    if len(page.partitions) > request.limit:
        raise ResponseError("partition page exceeded the requested limit")

    if page.cursor is not None:
        lower_bound = previous_cursor
        if lower_bound is None:
            lower_bound = -1 if request.first is None else request.first - 1

        if page.cursor <= lower_bound:
            raise ResponseError("partition page cursor did not advance")

        if request.last is not None and page.cursor > request.last:
            raise ResponseError("partition page cursor exceeded the requested range")

    return page.observer


def parse_range(value: str | None) -> tuple[int | None, int | None]:
    if value is None:
        return None, None

    pieces = value.split(":")
    if len(pieces) != 2 or not all(piece.isdecimal() for piece in pieces):
        raise ValueError("range must use the inclusive FROM:TO format")

    first, last = map(int, pieces)
    if first > last:
        raise ValueError("range FROM must be less than or equal to TO")

    return first, last


def render_page(page: PartitionsPage, *, budget_exhausted: bool = False) -> str:
    lines = [f"AE partitions · observer: {page.observer}", ""]
    lines.extend(_list_rows(page))
    lines.append("")

    if not page.partitions:
        message = "No non-empty partitions observed in this page."
        if page.incomplete:
            message = (
                "No non-empty partitions observed; replica observations are incomplete."
            )
        lines.extend([message, ""])

    lines.extend(_page_summary(page))
    if budget_exhausted:
        lines.extend(
            [
                "",
                f"Client scan budget reached; resume with --cursor {page.cursor}.",
            ]
        )

    return "\n".join(lines)


def render_partition(detail: PartitionDetail) -> str:
    entry = detail.partition
    reference = entry.replicas[0].node_id if entry.replicas else "none"
    lines = [
        f"AE partition {entry.pid}",
        f"Observer:   {detail.observer}",
        f"Reference:  {reference}",
        f"Result:     {_result(entry)}",
        "",
    ]

    if not entry.replicas:
        lines.append("No expected replicas in the observer's placement view.")

    rows = []
    for index, replica in enumerate(entry.replicas):
        relation = "reference" if index == 0 else _relation(entry.replicas[0], replica)
        rows.append((replica.node_id, _root_label(replica), relation))

    if rows:
        lines.extend(_table(("Replica", "Root", "Vs reference"), rows))

    if detail.incomplete:
        lines.extend(["", "Replica observations are incomplete."])

    return "\n".join(lines)


def _list_rows(page: PartitionsPage) -> list[str]:
    rows = []
    for entry in page.partitions:
        reference = entry.replicas[0] if entry.replicas else None
        root = "none" if reference is None else _root_label(reference)
        replicas = " · ".join(
            f"{replica.node_id}: {_relation(reference, replica)}"
            for replica in entry.replicas[1:]
        )
        rows.append((str(entry.pid), root, replicas or "no expected replicas"))

    return _table(("Partition", "Reference root", "Replicas"), rows)


def _table(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> list[str]:
    table = (headers, *rows)
    widths = [max(map(len, column)) for column in zip(*table, strict=True)]

    return [
        "    ".join(
            value.ljust(width) for value, width in zip(row, widths, strict=True)
        ).rstrip()
        for row in table
    ]


def _page_summary(page: PartitionsPage) -> list[str]:
    summary = f"{len(page.partitions)} partitions displayed · {page.scanned:,} scanned"
    if page.cursor is not None:
        summary += f" · next cursor: {page.cursor}"
    if page.incomplete:
        summary += " · incomplete observations"
    return [summary]


def _result(entry: PartitionRoots) -> str:
    if not entry.replicas:
        return "unknown"

    reference = entry.replicas[0]
    if reference.root is None:
        return "unknown"

    known = [replica for replica in entry.replicas if replica.root is not None]
    different = any(replica.root != reference.root for replica in known[1:])
    incomplete = len(known) != len(entry.replicas)

    if different:
        return "different · incomplete" if incomplete else "different"
    if incomplete:
        return "incomplete"
    if len(entry.replicas) == 1:
        return "not comparable"
    return "matched"


def _relation(reference: ReplicaRoot | None, replica: ReplicaRoot) -> str:
    if reference is None or reference.root is None:
        return "unknown"
    if replica.root is None:
        return replica.error or "unknown"
    return "match" if replica.root == reference.root else "different"


def _root_label(replica: ReplicaRoot) -> str:
    if replica.root is None:
        return replica.error or "unknown"

    if replica.empty:
        return "empty"

    return f"{replica.count:,} · {replica.digest:032x}"


def _json_page(
    page: PartitionsPage, *, budget_exhausted: bool = False
) -> dict[str, Any]:
    document = page.to_dict()
    document["client_budget_exhausted"] = budget_exhausted

    for partition in document["partitions"]:
        for replica in partition["replicas"]:
            root = replica["root"]
            replica["root"] = None if root is None else root.hex()
    return document


def _json_detail(detail: PartitionDetail) -> dict[str, Any]:
    document = detail.to_dict()
    document["incomplete"] = detail.incomplete
    for replica in document["partition"]["replicas"]:
        root = replica["root"]
        replica["root"] = None if root is None else root.hex()
    return document
