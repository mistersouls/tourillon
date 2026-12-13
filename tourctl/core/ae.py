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
import base64
import calendar
import json
import re
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from tourclient import AeService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.bootstrap.terminal import progress_writer
from tourctl.core.error import ErrorProfile, handle_error, raise_user_error
from tourctl.core.node_operation import OperationOutput
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json, render_table
from tourlib.exceptions import EnvelopeError, ResponseError
from tourlib.models.ae import (
    BucketDetail,
    BucketListPage,
    BucketListRequest,
    BucketReplica,
    BucketRequest,
    PartitionDetail,
    PartitionRequest,
    PartitionRoots,
    PartitionsPage,
    PartitionsRequest,
    ReplicaRoot,
    RunReport,
    RunRequest,
    VersionEntry,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)
from tourlib.models.members import validate_peer_address
from tourlib.utils.format import human_bytes

PARTITIONS_ERROR_PROFILE = ErrorProfile(
    action_failed="AE partition diagnostics failed",
    tls_failed="TLS setup or handshake failed during AE partition diagnostics",
    refused="Tourillon observer refused the AE diagnostics connection",
    unreachable="Unable to reach the AE observer",
    invalid_response="Tourillon observer returned invalid partition diagnostics",
)
PARTITION_SCAN_TIMEOUT = 60.0
BUCKETS_ERROR_PROFILE = ErrorProfile(
    action_failed="AE bucket diagnostics failed",
    tls_failed="TLS setup or handshake failed during AE bucket diagnostics",
    refused="Tourillon observer refused the AE diagnostics connection",
    unreachable="Unable to reach the AE observer",
    invalid_response="Tourillon observer returned invalid bucket diagnostics",
)
VERSIONS_ERROR_PROFILE = ErrorProfile(
    action_failed="AE version diagnostics failed",
    tls_failed="TLS setup or handshake failed during AE version diagnostics",
    refused="Tourillon observer refused the AE diagnostics connection",
    unreachable="Unable to reach the AE observer",
    invalid_response="Tourillon observer returned invalid version diagnostics",
)
_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_RELATIVE_TIME = re.compile(r"now(?:-(\d+)([smdy]))?\Z")
_RANGE = re.compile(
    r"(?P<first>\d+|now(?:-\d+[smdy])?|\d{4}-\d{2}-\d{2}"
    r"(?:T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z)?)"
    r":(?P<last>\d+|now(?:-\d+[smdy])?|\d{4}-\d{2}-\d{2}"
    r"(?:T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z)?)\Z"
)

type ProgressWriter = Callable[[OperationOutput], None]


async def run_ae(
    address1: str,
    request: RunRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        validate_peer_address(address1)
    except ValueError as exc:
        detail = f"Invalid AE run addresses: {exc}"
        raise_user_error(
            render_json({"result": "failed", "error": detail}) if as_json else detail
        )

    submitted = False
    try:
        async with peer_service("ae", address1, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            submitted = True
            report = await _run_with_progress(service, request, as_json=as_json)
    except RequestRejectedError as exc:
        detail = f"AE run rejected by {address1}: {exc}"
        raise_user_error(
            render_json({"result": "failed", "error": detail}) if as_json else detail
        )
    except (
        OSError,
        TimeoutError,
        ValueError,
        KeyError,
        EnvelopeError,
        UnknownServiceError,
    ) as exc:
        reason = handle_error(exc, context_name)
        detail = f"{reason}; run outcome unknown" if submitted else reason
        if as_json:
            raise_user_error(
                render_json(
                    {
                        "addresses": [address1, request.address],
                        "result": "unknown" if submitted else "failed",
                        "error": detail,
                    }
                )
            )
        raise_user_error(
            f"AE run {'outcome unknown' if submitted else 'failed'}: {detail}"
        )

    output = (
        render_json(_run_document(address1, report))
        if as_json
        else render_run(address1, report)
    )
    if report.result != "completed":
        raise_user_error(output)
    return output


async def _run_with_progress(
    service: AeService, request: RunRequest, *, as_json: bool
) -> RunReport:
    if as_json:
        return await service.run(request)

    loop = asyncio.get_running_loop()
    writer = progress_writer.get()
    writer(OperationOutput("AE run · connecting"))
    task = asyncio.create_task(service.run(request))
    started = loop.time()
    try:
        while not task.done():
            done, _ = await asyncio.wait((task,), timeout=5.0)
            if not done:
                minutes, seconds = divmod(int(loop.time() - started), 60)
                writer(
                    OperationOutput(
                        f"AE run · in progress · elapsed {minutes:02}:{seconds:02}",
                        live=True,
                    )
                )
        return await task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


def _run_document(address1: str, report: RunReport) -> dict[str, Any]:
    return {
        **report.to_dict(),
        "addresses": [address1, report.address],
        "progress": {
            "pulled": report.pulled,
            "pushed": report.pushed,
            "pulled_bytes": report.pulled_bytes,
            "pushed_bytes": report.pushed_bytes,
            "scanned": report.scanned,
            "elapsed_ms": int(report.elapsed_seconds * 1000),
        },
    }


def render_run(address1: str, report: RunReport) -> str:
    scope = f"AE run · partition: {report.pid}"
    if report.bucket is not None:
        scope += f" · bucket: {report.bucket}"
    minutes, seconds = divmod(int(report.elapsed_seconds), 60)
    lines = [
        scope,
        f"Initiator:  {report.initiator} ({address1})",
        f"Peer:       {report.peer or 'unknown'} ({report.address})",
        "",
        f"Result:     {report.result}",
        f"Before:     {report.before}",
        f"After:      {report.after}",
        f"Pulled:     {report.pulled} versions applied · {human_bytes(report.pulled_bytes)} received",
        f"Pushed:     {report.pushed} versions applied · {human_bytes(report.pushed_bytes)} sent",
        f"Scanned:    {report.scanned} version keys",
        f"Elapsed:    {minutes:02}:{seconds:02}",
    ]
    if report.error is not None:
        lines.append(f"Reason:     {report.error}")
    return "\n".join(lines)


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


async def inspect_buckets(
    address: str,
    request: BucketListRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            page = await service.buckets(request)
        _validate_bucket_page(page, request)
    except RequestRejectedError as exc:
        raise_user_error(f"AE bucket diagnostics rejected: {exc}")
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
        ResponseError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, BUCKETS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_bucket_page(page))

    return render_buckets(page)


async def inspect_bucket(
    address: str,
    request: BucketRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            detail = await service.bucket(request)
        if (detail.pid, detail.bucket_id) != (request.pid, request.bucket_id):
            raise ResponseError("bucket detail returned a different bucket")
    except RequestRejectedError as exc:
        raise_user_error(f"AE bucket diagnostics rejected: {exc}")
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
        ResponseError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, BUCKETS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_bucket_detail(detail))

    return render_bucket(detail)


async def inspect_versions(
    address: str,
    request: VersionsRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        request = _resume_versions_request(request)
    except ValueError as exc:
        raise_user_error(f"AE version cursor rejected: {exc}")

    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            page = await service.versions(request)
        _validate_versions_page(
            page, request.pid, request.limit, request.bucket_id, request.cursor
        )
        if page.cursor is not None:
            page = replace(page, cursor=_encode_versions_cursor(request, page.cursor))
    except RequestRejectedError as exc:
        raise_user_error(f"AE version diagnostics rejected: {exc}")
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
        ResponseError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, VERSIONS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_versions_page(page))

    return render_versions(page)


async def inspect_version(
    address: str,
    request: VersionRequest,
    *,
    as_json: bool,
    tourconf: str | Path | None,
    context_name: str | None,
) -> str:
    try:
        async with peer_service("ae", address, tourconf, context_name) as service:
            assert isinstance(service, AeService)
            page = await service.version(request)
        _validate_versions_page(
            page,
            request.pid,
            request.limit,
            None,
            request.cursor,
        )
        if any(
            (entry.wall_ms, entry.counter, entry.node_id)
            != (request.wall_ms, request.counter, request.node_id)
            for entry in page.versions
        ):
            raise ResponseError("version detail returned a different HLC")
    except RequestRejectedError as exc:
        raise_user_error(f"AE version diagnostics rejected: {exc}")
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
        ResponseError,
        UnknownServiceError,
    ) as exc:
        raise_user_error(handle_error(exc, context_name, VERSIONS_ERROR_PROFILE))

    if as_json:
        return render_json(_json_versions_page(page))

    return render_version(page, request)


def parse_version_range(value: str | None) -> tuple[int | None, int | None]:
    if value is None:
        return None, None

    now = datetime.now(UTC)
    if _DATE_ONLY.fullmatch(value):
        first = datetime.combine(date.fromisoformat(value), time.min, UTC)
        return _milliseconds(first), _milliseconds(first + timedelta(days=1)) - 1

    match = _RANGE.fullmatch(value)
    if match is None:
        raise ValueError("range must use the inclusive FROM:TO format")

    first = _resolve_wall_ms(match.group("first"), now)
    last = _resolve_wall_ms(match.group("last"), now)
    return min(first, last), max(first, last)


def parse_hlc(value: str) -> tuple[int, int, str]:
    try:
        wall_ms, counter, node_id = value.split(":", 2)
        return int(wall_ms), int(counter), node_id
    except ValueError as exc:
        raise ValueError("HLC must use wall_ms:counter:node_id format") from exc


def _resolve_wall_ms(value: str, now: datetime) -> int:
    if value.isdecimal():
        return int(value)

    relative = _RELATIVE_TIME.fullmatch(value)
    if relative is not None:
        amount_text, unit = relative.groups()
        if amount_text is None:
            return _milliseconds(now)
        amount = int(amount_text)
        if unit == "y":
            target_year = now.year - amount
            target_day = min(now.day, calendar.monthrange(target_year, now.month)[1])
            return _milliseconds(now.replace(year=target_year, day=target_day))
        scale = {"s": 1, "m": 60, "d": 86400}[unit]
        return _milliseconds(now - timedelta(seconds=amount * scale))

    if _DATE_ONLY.fullmatch(value):
        return _milliseconds(datetime.combine(date.fromisoformat(value), time.min, UTC))

    return _milliseconds(datetime.fromisoformat(value[:-1] + "+00:00"))


def _milliseconds(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _resume_versions_request(request: VersionsRequest) -> VersionsRequest:
    token = request.cursor
    if token is None or not token.startswith("v1."):
        return request

    try:
        token_data = json.loads(base64.urlsafe_b64decode(token[3:] + "=="))
        stored = VersionsRequest.from_dict(token_data["request"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("cursor is malformed") from exc

    if (
        not isinstance(token_data, dict)
        or type(token_data.get("version")) is not int
        or token_data["version"] != 1
        or stored.cursor is None
    ):
        raise ValueError("cursor is malformed")
    if (request.pid, request.bucket_id, request.namespace) != (
        stored.pid,
        stored.bucket_id,
        stored.namespace,
    ):
        raise ValueError("cursor does not match the partition, bucket, or namespace")
    if (
        request.first_wall_ms is not None
        and request.first_wall_ms != stored.first_wall_ms
    ) or (
        request.last_wall_ms is not None and request.last_wall_ms != stored.last_wall_ms
    ):
        raise ValueError("cursor does not match the requested time range")

    return replace(
        request,
        first_wall_ms=stored.first_wall_ms,
        last_wall_ms=stored.last_wall_ms,
        cursor=stored.cursor,
    )


def _encode_versions_cursor(request: VersionsRequest, cursor: str) -> str:
    stored = replace(request, cursor=cursor)
    document = json.dumps(
        {"version": 1, "request": stored.to_dict()},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()

    return "v1." + base64.urlsafe_b64encode(document).decode("ascii").rstrip("=")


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


def _validate_bucket_page(page: BucketListPage, request: BucketListRequest) -> None:
    if page.pid != request.pid:
        raise ResponseError("bucket page returned a different partition")
    if len(page.buckets) > request.limit:
        raise ResponseError("bucket page exceeded the requested limit")
    if request.cursor is not None and any(
        entry.bucket_id >= request.cursor for entry in page.buckets
    ):
        raise ResponseError("bucket page did not continue below the cursor")
    if len(page.buckets) == request.limit and page.cursor is None:
        raise ResponseError("full bucket page did not return a cursor")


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
        lines.extend(render_table(("Replica", "Root", "Vs reference"), rows))

    if detail.incomplete:
        lines.extend(["", "Replica observations are incomplete."])

    return "\n".join(lines)


def render_buckets(page: BucketListPage) -> str:
    reference = page.replicas[0] if page.replicas else "none"
    lines = [
        f"AE buckets · partition: {page.pid} · observer: {page.observer}",
        f"Reference: {reference}",
        "",
    ]
    rows = []

    for bucket in page.buckets:
        first = bucket.replicas[0] if bucket.replicas else None
        label = "—" if first is None else _bucket_label(first)
        comparisons = " · ".join(
            f"{replica.node_id}: {_bucket_relation(first, replica)}"
            for replica in bucket.replicas[1:]
        )
        rows.append(
            (str(bucket.bucket_id), label, comparisons or "no expected replicas")
        )

    if rows:
        lines.extend(render_table(("ID", "Bucket", "Replica"), rows))
    else:
        lines.append("No buckets observed.")

    lines.append("")
    summary = f"{len(page.buckets)} buckets displayed"
    if page.cursor is not None:
        summary += f" · next cursor: {page.cursor}"
    if page.incomplete:
        summary += " · incomplete observations"
    lines.append(summary)

    return "\n".join(lines)


def render_bucket(detail: BucketDetail) -> str:
    reference = detail.replicas[0] if detail.replicas else None
    reference_name = "none" if reference is None else reference.node_id
    lines = [
        f"AE bucket {detail.bucket_id} · partition {detail.pid}",
        f"Observer:   {detail.observer}",
        f"Reference:  {reference_name}",
        f"Result:     {_bucket_result(detail)}",
        "",
    ]
    if not detail.replicas:
        lines.append("No expected replicas in the observer's placement view.")

    rows = [
        (
            replica.node_id,
            _bucket_label(replica),
            "reference" if index == 0 else _bucket_relation(reference, replica),
        )
        for index, replica in enumerate(detail.replicas)
    ]
    if rows:
        lines.extend(render_table(("Replica", "Bucket", "Vs reference"), rows))
    if detail.incomplete:
        lines.extend(["", "Replica observations are incomplete."])

    return "\n".join(lines)


def render_versions(page: VersionsPage) -> str:
    reference = page.replicas[0] if page.replicas else "none"
    lines = [
        f"AE versions · partition: {page.pid} · bucket: {page.bucket_id} · "
        f"observer: {page.observer}",
        f"Reference: {reference}",
        "",
    ]
    rows = []

    for version in page.versions:
        reference_presence = _version_presence(version, 0)
        comparisons = " · ".join(
            f"{replica.node_id}: {_presence(replica.present)}"
            for replica in version.replicas[1:]
        )
        rows.append(
            (
                _version_hlc(version),
                _namespace_label(version.namespace),
                reference_presence,
                comparisons or "no expected replicas",
            )
        )

    if rows:
        lines.extend(
            render_table(
                ("Version", "Namespace", "Reference", "Replica comparison"),
                rows,
            )
        )
    else:
        lines.append("No versions observed.")

    lines.append("")
    summary = f"{len(page.versions)} versions displayed"
    if page.cursor is not None:
        summary += f" · next cursor: {page.cursor}"
    if page.incomplete:
        summary += " · incomplete observations"
    lines.append(summary)

    return "\n".join(lines)


def render_version(page: VersionsPage, request: VersionRequest) -> str:
    reference = page.replicas[0] if page.replicas else "none"
    lines = [
        f"AE version · partition: {page.pid} · bucket: {page.bucket_id} · "
        f"observer: {page.observer}",
        f"Version:   {request.wall_ms}:{request.counter}:{request.node_id}",
    ]

    if not page.versions:
        lines.extend(["", "No matching versions observed."])
    else:
        for index, version in enumerate(page.versions):
            if index:
                lines.append("")
            lines.extend(
                [
                    f"Namespace: {_namespace_label(version.namespace)}",
                    f"Key:       {base64.b64encode(version.key).decode('ascii')} "
                    "(base64)",
                    f"Reference: {reference}",
                    "",
                ]
            )
            if version.replicas:
                lines.extend(
                    render_table(
                        ("Replica", "Presence"),
                        [
                            (replica.node_id, _presence(replica.present))
                            for replica in version.replicas
                        ],
                    )
                )
            else:
                lines.append("No expected replicas in the observer's placement view.")

    if page.cursor is not None:
        lines.extend(["", f"More matches · next cursor: {page.cursor}"])
    if page.incomplete:
        lines.extend(["", "Replica observations are incomplete."])

    return "\n".join(lines)


def _validate_versions_page(
    page: VersionsPage,
    pid: int,
    limit: int,
    bucket_id: int | None,
    previous_cursor: str | None,
) -> None:
    if page.pid != pid:
        raise ResponseError("version page returned a different partition")
    if bucket_id is not None and page.bucket_id != bucket_id:
        raise ResponseError("version page returned a different bucket")
    if len(page.versions) > limit:
        raise ResponseError("version page exceeded the requested limit")
    if page.cursor is not None and page.cursor == previous_cursor:
        raise ResponseError("version page cursor did not advance")


def _version_hlc(version: VersionEntry) -> str:
    return f"{version.wall_ms}:{version.counter}:{version.node_id}"


def _version_presence(version: VersionEntry, index: int) -> str:
    if index >= len(version.replicas):
        return "unknown"

    return _presence(version.replicas[index].present)


def _presence(value: bool | None) -> str:
    return "present" if value is True else "absent" if value is False else "unknown"


def _namespace_label(value: bytes) -> str:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        return f"0x{value.hex()}"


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

    return render_table(("Partition", "Reference root", "Replicas"), rows)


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


def _bucket_label(replica: BucketReplica) -> str:
    if replica.error is not None:
        return replica.error
    if replica.cell is None:
        return "—"
    count = int.from_bytes(replica.cell[:8], "big")
    digest = replica.cell[8:].hex()

    return f"{count:,} · {digest}"


def _bucket_relation(reference: BucketReplica | None, replica: BucketReplica) -> str:
    if replica.error is not None:
        return replica.error
    if replica.cell is None:
        return "absent"
    if reference is None or reference.error is not None or reference.cell is None:
        return "present"
    return "match" if replica.cell == reference.cell else "different"


def _bucket_result(detail: BucketDetail) -> str:
    if not detail.replicas:
        return "unknown"

    reference = detail.replicas[0]
    if reference.error is not None:
        return "incomplete"

    known = [replica for replica in detail.replicas if replica.error is None]
    if not any(replica.cell is not None for replica in known):
        return "incomplete" if detail.incomplete else "absent"

    different = any(replica.cell != reference.cell for replica in known[1:])
    if detail.incomplete:
        return "different · incomplete" if different else "incomplete"
    if len(known) == 1:
        return "not comparable"
    return "different" if different else "matched"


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


def _json_bucket_page(page: BucketListPage) -> dict[str, Any]:
    document = page.to_dict()
    for bucket in document["buckets"]:
        for replica in bucket["replicas"]:
            cell = replica["cell"]
            replica["cell"] = None if cell is None else cell.hex()
    return document


def _json_bucket_detail(detail: BucketDetail) -> dict[str, Any]:
    document = detail.to_dict()
    for replica in document["replicas"]:
        cell = replica["cell"]
        replica["cell"] = None if cell is None else cell.hex()
    document["incomplete"] = detail.incomplete
    return document


def _json_versions_page(page: VersionsPage) -> dict[str, Any]:
    document = page.to_dict()
    for version in document["versions"]:
        version["namespace"] = base64.b64encode(version["namespace"]).decode("ascii")
        version["key"] = base64.b64encode(version["key"]).decode("ascii")

    return document
