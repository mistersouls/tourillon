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
import json
import re
from contextlib import asynccontextmanager, redirect_stdout
from io import StringIO
from unittest.mock import AsyncMock, MagicMock

import pytest

from tourclient import AeService
from tourclient.exception import RequestRejectedError
from tourctl.bootstrap.main import main
from tourctl.bootstrap.terminal import progress_writer
from tourctl.core.ae import (
    _encode_versions_cursor,
    _resume_versions_request,
    inspect_bucket,
    inspect_buckets,
    inspect_partitions,
    parse_hlc,
    parse_version_range,
    render_page,
    render_partition,
)
from tourctl.core.node_operation import OperationOutput
from tourlib.models.ae import (
    BucketDetail,
    BucketEntry,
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
    VersionReplica,
    VersionRequest,
    VersionsPage,
    VersionsRequest,
)

pytestmark = pytest.mark.tourctl
ADDRESS = "127.0.0.1:7001"
_ROOT = bytes(7) + b"\x01" + bytes(16)


def test_run_command_targets_initiator_and_renders_report(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    report = RunReport(
        "node-1",
        "node-2",
        "localhost:7002",
        42,
        18,
        "completed",
        "different",
        "match",
        2,
        3,
        1024,
        2048,
        10,
        2.0,
        None,
    )
    partition_service.run = AsyncMock(return_value=report)
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, "localhost:7002", "42", "--bucket", "18"])
    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE run · partition: 42 · bucket: 18" in output
    assert "Result:     completed" in output
    assert "After:      match" in output
    partition_service.run.assert_awaited_once_with(RunRequest("localhost:7002", 42, 18))


def test_run_command_outputs_failed_report_as_json(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    partition_service.run = AsyncMock(
        return_value=RunReport(
            "node-1",
            None,
            "localhost:7002",
            42,
            None,
            "failed",
            "unknown",
            "unknown",
            0,
            0,
            0,
            0,
            0,
            0.1,
            "peer unavailable",
        )
    )
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, "localhost:7002", "42", "--json"])
    assert exc.value.code != 0
    payload = json.loads(str(exc.value.code))
    assert payload["result"] == "failed"
    assert payload["addresses"] == [ADDRESS, "localhost:7002"]
    assert payload["error"] == "peer unavailable"


def test_run_same_address_returns_initiator_identity_failure(
    partition_service: MagicMock,
) -> None:
    partition_service.run = AsyncMock(
        return_value=RunReport(
            "node-1",
            "node-1",
            ADDRESS,
            42,
            None,
            "failed",
            "unknown",
            "unknown",
            0,
            0,
            0,
            0,
            0,
            0.1,
            "two distinct nodes are required",
        )
    )
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, ADDRESS, "42", "--json"])
    payload = json.loads(str(exc.value.code))
    assert payload["result"] == "failed"
    assert payload["peer"] == "node-1"
    assert "distinct" in payload["error"]
    partition_service.run.assert_awaited_once_with(RunRequest(ADDRESS, 42))


@pytest.mark.parametrize(
    ("address1", "address2", "pid"),
    [(ADDRESS, "bad", "42"), ("bad", ADDRESS, "42"), (ADDRESS, ADDRESS, "-1")],
)
def test_run_invalid_input_emits_json_failure(address1, address2, pid) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", address1, address2, pid, "--json"])
    payload = json.loads(str(exc.value.code))
    assert payload["result"] == "failed"
    assert payload["error"]


def test_run_rejection_emits_json_failure(partition_service: MagicMock) -> None:
    partition_service.run = AsyncMock(
        side_effect=RequestRejectedError("aediag.run", {"message": "no"})
    )
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, "localhost:7002", "42", "--json"])
    payload = json.loads(str(exc.value.code))
    assert payload["result"] == "failed"
    assert "no" in payload["error"]


def test_run_command_outputs_completed_report_as_json(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    partition_service.run = AsyncMock(
        return_value=RunReport(
            "node-1",
            "node-2",
            "localhost:7002",
            42,
            None,
            "completed",
            "match",
            "match",
            1,
            0,
            1024,
            0,
            5,
            1.25,
            None,
        )
    )
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, "localhost:7002", "42", "--json"])
    assert exc.value.code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["progress"]["elapsed_ms"] == 1250
    assert payload["progress"]["pulled_bytes"] == 1024


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError("offline"),
        RequestRejectedError("aediag.run", {"message": "no"}),
    ],
)
def test_run_command_reports_connection_or_rejection(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str], error: Exception
) -> None:
    partition_service.run = AsyncMock(side_effect=error)
    with pytest.raises(SystemExit) as exc:
        main(["ae", "run", ADDRESS, "localhost:7002", "42"])
    assert exc.value.code != 0
    assert "AE run" in str(exc.value.code)


class _Terminal(StringIO):
    def isatty(self) -> bool:
        return True


@pytest.fixture
def partition_service(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    service = MagicMock(spec=AeService)
    partition = PartitionRoots(42, (ReplicaRoot("node-2", _ROOT),))
    service.partitions = AsyncMock(
        return_value=PartitionsPage(
            "node-1",
            (partition,),
            None,
            1,
            False,
            65536,
        )
    )
    service.partition = AsyncMock(return_value=PartitionDetail("node-1", partition))
    bucket = BucketReplica("node-2", _ROOT)
    service.buckets = AsyncMock(
        return_value=BucketListPage(
            "node-1",
            42,
            ("node-2", "node-3"),
            (BucketEntry(18, (bucket, BucketReplica("node-3", None))),),
            18,
            False,
        )
    )
    service.bucket = AsyncMock(
        return_value=BucketDetail(
            "node-1",
            42,
            18,
            (bucket, BucketReplica("node-3", bytes(7) + b"\x02" + bytes(16))),
        )
    )
    version_entry = VersionEntry(
        1000,
        0,
        "node-1",
        b"users",
        b"alice",
        (VersionReplica("node-2", True), VersionReplica("node-3", False)),
    )
    version_page = VersionsPage(
        "node-1",
        42,
        0,
        ("node-2", "node-3"),
        (version_entry,),
        None,
        False,
    )
    service.versions = AsyncMock(return_value=version_page)
    service.version = AsyncMock(return_value=version_page)

    @asynccontextmanager
    async def connect(name: str, address: str, tourconf, context_name):
        assert name == "ae"
        assert address == ADDRESS
        yield service

    monkeypatch.setattr("tourctl.core.ae.peer_service", connect)
    return service


def test_partitions_command_uses_range_and_owned_filters(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "ae",
                "partitions",
                ADDRESS,
                "--limit",
                "1",
                "--cursor",
                "40",
                "--owned",
                "node-2",
                "--range",
                "41:80",
            ]
        )

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE partitions · observer: node-1" in output
    assert f"42           1 · {'0' * 32}    no expected replicas" in output
    partition_service.partitions.assert_awaited_once_with(
        PartitionsRequest(limit=1, cursor=40, owned="node-2", first=41, last=80)
    )


@pytest.mark.parametrize(
    ("incomplete", "message"),
    [
        (False, "No non-empty partitions observed in this page."),
        (
            True,
            "No non-empty partitions observed; replica observations are incomplete.",
        ),
    ],
)
def test_empty_partition_page_renders_message_and_cursor(
    incomplete: bool, message: str
) -> None:
    page = PartitionsPage(
        "observer",
        (),
        cursor=31,
        scanned=32,
        incomplete=incomplete,
        partition_count=65536,
    )

    output = render_page(page)

    assert message in output.splitlines()
    assert "0 partitions displayed · 32 scanned · next cursor: 31" in output


def test_partitions_follows_cursor_and_reduces_the_remaining_limit(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    first_page = PartitionsPage(
        "node-1",
        tuple(
            PartitionRoots(pid, (ReplicaRoot("node-2", _ROOT),)) for pid in (41, 42, 43)
        ),
        cursor=43,
        scanned=3,
        incomplete=False,
        partition_count=65536,
    )
    second_page = PartitionsPage(
        "node-1",
        (PartitionRoots(44, (ReplicaRoot("node-2", _ROOT),)),),
        cursor=None,
        scanned=1,
        incomplete=False,
        partition_count=65536,
    )
    partition_service.partitions.side_effect = [first_page, second_page]

    with pytest.raises(SystemExit) as exc:
        main(
            [
                "ae",
                "partitions",
                ADDRESS,
                "--limit",
                "4",
                "--cursor",
                "40",
                "--owned",
                "node-2",
                "--range",
                "40:80",
            ]
        )

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "4 partitions displayed · 4 scanned" in output
    assert partition_service.partitions.await_args_list[0].args[0] == PartitionsRequest(
        limit=4, cursor=40, owned="node-2", first=40, last=80
    )
    assert partition_service.partitions.await_args_list[1].args[0] == PartitionsRequest(
        limit=1, cursor=43, owned="node-2", first=40, last=80
    )


def test_partitions_continues_after_an_empty_page_with_a_cursor(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    partition_service.partitions.side_effect = [
        PartitionsPage(
            "node-1",
            (),
            cursor=4095,
            scanned=4096,
            incomplete=False,
            partition_count=65536,
        ),
        PartitionsPage(
            "node-1",
            (PartitionRoots(4600, (ReplicaRoot("node-2", _ROOT),)),),
            cursor=None,
            scanned=905,
            incomplete=False,
            partition_count=65536,
        ),
    ]

    with pytest.raises(SystemExit) as exc:
        main(["ae", "partitions", ADDRESS, "--limit", "1", "--range", "0:5000"])

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "4600" in output
    assert "1 partitions displayed · 5,001 scanned" in output
    assert "next cursor" not in output
    assert partition_service.partitions.await_count == 2


async def test_partition_scan_reports_progress_after_each_page(
    partition_service: MagicMock,
) -> None:
    partition_service.partitions.side_effect = [
        PartitionsPage(
            "node-1",
            (),
            cursor=4095,
            scanned=4096,
            incomplete=False,
            partition_count=65536,
        ),
        PartitionsPage(
            "node-1",
            (PartitionRoots(4600, (ReplicaRoot("node-2", _ROOT),)),),
            cursor=None,
            scanned=905,
            incomplete=False,
            partition_count=65536,
        ),
    ]
    updates: list[OperationOutput] = []

    await inspect_partitions(
        ADDRESS,
        PartitionsRequest(limit=1, first=0, last=5000),
        as_json=False,
        tourconf=None,
        context_name=None,
        progress=updates.append,
    )

    assert [update.text for update in updates] == [
        "Partition scan · 4,096 / 5,001 scanned · 0 / 1 found",
        "Partition scan · 5,001 / 5,001 scanned · 1 / 1 found",
    ]
    assert all(update.live and update.live_only for update in updates)


async def test_partition_scan_progress_counts_from_the_resume_cursor(
    partition_service: MagicMock,
) -> None:
    partition_service.partitions.return_value = PartitionsPage(
        "node-1", (), None, 900, False, 1000
    )
    updates: list[OperationOutput] = []

    await inspect_partitions(
        ADDRESS,
        PartitionsRequest(cursor=99),
        as_json=False,
        tourconf=None,
        context_name=None,
        progress=updates.append,
    )

    assert [update.text for update in updates] == [
        "Partition scan · 900 / 900 scanned · 0 / 20 found"
    ]


@pytest.mark.parametrize("as_json", [False, True])
def test_partitions_command_streams_progress_except_as_json(
    partition_service: MagicMock, as_json: bool
) -> None:
    updates: list[OperationOutput] = []
    token = progress_writer.set(updates.append)
    args = ["ae", "partitions", ADDRESS, *(["--json"] if as_json else [])]

    try:
        with pytest.raises(SystemExit) as exc:
            main(args)
    finally:
        progress_writer.reset(token)

    assert exc.value.code == 0
    assert len(updates) == (0 if as_json else 1)


def test_one_shot_progress_line_is_finished_before_the_report(
    partition_service: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("TERM", "xterm")
    terminal = _Terminal()

    with redirect_stdout(terminal), pytest.raises(SystemExit) as exc:
        main(["ae", "partitions", ADDRESS])

    assert exc.value.code == 0
    plain = re.sub(r"\x1b\[[0-9;]*m", "", terminal.getvalue())
    assert (
        "\rPartition scan · 1 / 65,536 scanned · 1 / 20 found\n\n"
        "AE partitions · observer: node-1\n"
    ) in plain


@pytest.mark.parametrize("as_json", [False, True])
def test_scan_budget_returns_partial_results_and_resume_cursor(
    partition_service: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    as_json: bool,
) -> None:
    calls = 0

    async def inspect_page(request: PartitionsRequest) -> PartitionsPage:
        nonlocal calls
        calls += 1
        if calls == 1:
            return PartitionsPage(
                "node-1",
                (),
                cursor=4095,
                scanned=4096,
                incomplete=False,
                partition_count=65536,
            )

        await asyncio.Event().wait()

    partition_service.partitions.side_effect = inspect_page
    monkeypatch.setattr("tourctl.core.ae.PARTITION_SCAN_TIMEOUT", 0.01)
    args = ["ae", "partitions", ADDRESS]
    if as_json:
        args.append("--json")

    with pytest.raises(SystemExit) as exc:
        main(args)

    assert exc.value.code == 0
    output = capsys.readouterr().out
    if as_json:
        document = json.loads(output)
        assert document["client_budget_exhausted"] is True
        assert document["cursor"] == 4095
    else:
        assert "Client scan budget reached; resume with --cursor 4095." in output
        assert "next cursor: 4095" in output


def test_partitions_rejects_a_non_advancing_server_cursor(
    partition_service: MagicMock,
) -> None:
    stalled_page = PartitionsPage(
        "node-1", (), cursor=10, scanned=11, incomplete=False, partition_count=65536
    )
    partition_service.partitions.side_effect = [stalled_page, stalled_page]

    with pytest.raises(SystemExit, match="invalid partition diagnostics"):
        main(["ae", "partitions", ADDRESS])


def test_partition_command_renders_a_detail_for_empty_roots(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "partition", ADDRESS, "42"])

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE partition 42" in output
    assert "Result:     not comparable" in output
    assert "Replica    Root" in output
    assert f"node-2     1 · {'0' * 32}    reference" in output
    partition_service.partition.assert_awaited_once_with(PartitionRequest(42))


def test_partition_detail_columns_align_for_different_node_id_lengths() -> None:
    page = PartitionsPage(
        "observer",
        (
            PartitionRoots(
                42,
                (
                    ReplicaRoot("node-1", _ROOT),
                    ReplicaRoot("a-longer-node-id", _ROOT),
                ),
            ),
        ),
        None,
        1,
        False,
        65536,
    )

    detail = PartitionDetail("observer", page.partitions[0])
    detail_lines = render_partition(detail).splitlines()
    detail_header = next(line for line in detail_lines if line.startswith("Replica"))
    detail_rows = detail_lines[
        detail_lines.index(detail_header) + 1 : detail_lines.index(detail_header) + 3
    ]
    assert detail_header.index("Root") - len("a-longer-node-id") == 4
    assert detail_header.index("Root") == detail_rows[0].index("1 · ")
    assert detail_header.index("Vs reference") == detail_rows[0].index("reference")
    assert detail_header.index("Vs reference") == detail_rows[1].index("match")

    list_lines = render_page(page).splitlines()
    list_header = next(line for line in list_lines if line.startswith("Partition"))
    list_row = list_lines[list_lines.index(list_header) + 1]
    assert list_header.index("Reference root") - len("Partition") == 4
    assert list_header.index("Reference root") == list_row.index("1 · ")
    assert list_header.index("Replicas") == list_row.index("a-longer-node-id")


def test_partition_json_keeps_full_root_as_hex(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "partition", ADDRESS, "42", "--json"])

    assert exc.value.code == 0
    document = json.loads(capsys.readouterr().out)
    assert document["partition"]["replicas"][0]["root"] == _ROOT.hex()


def test_bucket_commands_list_and_inspect_replica_cells(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "buckets", ADDRESS, "42", "--limit", "1", "--cursor", "20"])

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE buckets · partition: 42 · observer: node-1" in output
    assert f"1 · {'0' * 32}" in output
    assert "…" not in output
    assert "node-3: absent" in output
    assert "1 buckets displayed · next cursor: 18" in output
    partition_service.buckets.assert_awaited_once_with(
        BucketListRequest(pid=42, limit=1, cursor=20)
    )

    with pytest.raises(SystemExit) as exc:
        main(["ae", "bucket", ADDRESS, "42", "18"])

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE bucket 18 · partition 42" in output
    assert "Result:     different" in output
    assert partition_service.bucket.await_args.args[0] == BucketRequest(42, 18)


def test_version_commands_render_namespace_as_second_list_column(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "ae",
                "versions",
                ADDRESS,
                "42",
                "0",
                "--namespace",
                "users",
                "--limit",
                "1",
            ]
        )

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE versions · partition: 42 · bucket: 0 · observer: node-1" in output
    assert re.search(r"^Version\s+Namespace", output, re.MULTILINE)
    assert "1000:0:node-1" in output
    assert "users" in output
    partition_service.versions.assert_awaited_once_with(
        VersionsRequest(42, 0, namespace="users", limit=1)
    )

    with pytest.raises(SystemExit) as exc:
        main(["ae", "version", ADDRESS, "42", "1000:0:node-1"])

    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "AE version · partition: 42 · bucket: 0 · observer: node-1" in output
    assert "Namespace: users" in output
    assert "Key:       YWxpY2U= (base64)" in output
    assert re.search(r"^Replica\s+Presence", output, re.MULTILINE)
    assert "YWxpY2U=" in output
    partition_service.version.assert_awaited_once_with(
        VersionRequest(42, 1000, 0, "node-1")
    )


def test_version_json_encodes_namespace_and_key_bytes(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "versions", ADDRESS, "42", "0", "--json"])

    assert exc.value.code == 0
    document = json.loads(capsys.readouterr().out)
    assert document["versions"][0]["namespace"] == "dXNlcnM="
    assert document["versions"][0]["key"] == "YWxpY2U="


def test_version_range_parser_accepts_numeric_utc_date_and_relative_ranges() -> None:
    assert parse_version_range("200:100") == (100, 200)
    assert parse_version_range("2024-11-29") == (
        1732838400000,
        1732924799999,
    )
    first, last = parse_version_range("now:now-30s")
    assert last - first <= 30000
    assert last - first >= 29000
    assert parse_hlc("1000:0:node-1") == (1000, 0, "node-1")


def test_version_range_parser_rejects_malformed_input(
    partition_service: MagicMock,
) -> None:
    with pytest.raises(SystemExit, match="inclusive FROM:TO"):
        main(
            [
                "ae",
                "versions",
                ADDRESS,
                "42",
                "0",
                "--range",
                "2024-11-29T00:00:00Z",
            ]
        )

    partition_service.versions.assert_not_awaited()


def test_versions_cursor_keeps_resolved_filters_across_pages() -> None:
    request = VersionsRequest(
        42,
        18,
        namespace="users",
        first_wall_ms=100,
        last_wall_ms=200,
    )
    cursor = _encode_versions_cursor(request, "aabb")

    resumed = _resume_versions_request(
        VersionsRequest(42, 18, namespace="users", limit=3, cursor=cursor)
    )

    assert resumed == VersionsRequest(
        42,
        18,
        namespace="users",
        first_wall_ms=100,
        last_wall_ms=200,
        limit=3,
        cursor="aabb",
    )


@pytest.mark.parametrize("command", ["buckets", "bucket"])
def test_bucket_commands_render_complete_cells_as_json(
    partition_service: MagicMock,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    args = ["ae", command, ADDRESS, "42"]
    if command == "bucket":
        args.append("18")
    args.append("--json")

    with pytest.raises(SystemExit) as exc:
        main(args)

    assert exc.value.code == 0
    document = json.loads(capsys.readouterr().out)
    replica = (
        document["buckets"][0]["replicas"][0]
        if command == "buckets"
        else document["replicas"][0]
    )
    assert replica["cell"] == _ROOT.hex()


def test_bucket_diagnostics_reject_mismatched_response(
    partition_service: MagicMock,
) -> None:
    partition_service.buckets.return_value = BucketListPage(
        "node-1", 43, (), (), None, False
    )

    with pytest.raises(SystemExit, match="invalid bucket diagnostics"):
        asyncio.run(
            inspect_buckets(
                ADDRESS,
                BucketListRequest(42),
                as_json=False,
                tourconf=None,
                context_name=None,
            )
        )

    partition_service.bucket.return_value = BucketDetail("node-1", 42, 19, ())
    with pytest.raises(SystemExit, match="invalid bucket diagnostics"):
        asyncio.run(
            inspect_bucket(
                ADDRESS,
                BucketRequest(42, 18),
                as_json=False,
                tourconf=None,
                context_name=None,
            )
        )


@pytest.mark.parametrize(
    ("service_method", "args"),
    [
        ("buckets", ["ae", "buckets", ADDRESS, "42"]),
        ("bucket", ["ae", "bucket", ADDRESS, "42", "18"]),
    ],
)
def test_bucket_commands_report_connectivity_failures(
    partition_service: MagicMock,
    service_method: str,
    args: list[str],
) -> None:
    getattr(partition_service, service_method).side_effect = ConnectionRefusedError(
        "refused"
    )

    with pytest.raises(
        SystemExit, match="observer refused the AE diagnostics connection"
    ):
        main(args)


@pytest.mark.parametrize(
    ("service_method", "kind", "args"),
    [
        (
            "buckets",
            "aediag.buckets",
            ["ae", "buckets", ADDRESS, "42"],
        ),
        (
            "bucket",
            "aediag.bucket",
            ["ae", "bucket", ADDRESS, "42", "18"],
        ),
    ],
)
def test_bucket_commands_report_observer_rejections(
    partition_service: MagicMock,
    service_method: str,
    kind: str,
    args: list[str],
) -> None:
    getattr(partition_service, service_method).side_effect = RequestRejectedError(
        kind, {"message": "invalid bucket request"}
    )

    with pytest.raises(
        SystemExit, match="AE bucket diagnostics rejected: invalid bucket request"
    ):
        main(args)


def test_partitions_rejection_is_actionable(
    partition_service: MagicMock,
) -> None:
    partition_service.partitions.side_effect = RequestRejectedError(
        "aediag.partitions", {"message": "unknown node"}
    )

    with pytest.raises(
        SystemExit, match="AE partition diagnostics rejected: unknown node"
    ):
        main(["ae", "partitions", ADDRESS, "--owned", "missing"])


def test_partitions_reports_invalid_range_without_connecting(
    partition_service: MagicMock,
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["ae", "partitions", ADDRESS, "--range", "10:2"])

    assert "less than or equal" in str(exc.value)
    partition_service.partitions.assert_not_awaited()


def test_partitions_connectivity_failure_has_observer_context(
    partition_service: MagicMock, capsys: pytest.CaptureFixture[str]
) -> None:
    partition_service.partitions.side_effect = ConnectionRefusedError("refused")

    with pytest.raises(
        SystemExit, match="observer refused the AE diagnostics connection"
    ):
        main(["ae", "partitions", ADDRESS])
