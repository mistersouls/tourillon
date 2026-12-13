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

import pytest

from tourlib.exceptions import ValidationError
from tourlib.models.ae import (
    MAX_BUCKET_ID,
    MAX_BUCKET_PAGE,
    MAX_PARTITION_PAGE,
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

pytestmark = pytest.mark.tourlib


def test_run_models_round_trip() -> None:
    request = RunRequest("127.0.0.1:7001", 42, MAX_BUCKET_ID)
    report = RunReport(
        "node-1",
        "node-2",
        request.address,
        42,
        request.bucket,
        "completed",
        "different",
        "match",
        2,
        3,
        10,
        20,
        4,
        1.25,
        None,
    )
    assert RunRequest.from_dict(request.to_dict()) == request
    assert RunReport.from_dict(report.to_dict()) == report


@pytest.mark.parametrize(
    "values",
    [
        {"address": "bad", "pid": 42, "bucket": None},
        {"address": "localhost:42", "pid": True, "bucket": None},
        {"address": "localhost:42", "pid": 42, "bucket": MAX_BUCKET_ID + 1},
        {"address": "localhost:42", "pid": 42},
        {"address": "localhost:42", "pid": 42, "bucket": None, "extra": 0},
    ],
)
def test_run_request_rejects_malformed_values(values: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        RunRequest.from_dict(values)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("result", "other"),
        ("before", "same"),
        ("after", None),
        ("after", "different"),
        ("pulled", True),
        ("scanned", -1),
        ("elapsed_seconds", float("nan")),
        ("error", ""),
        ("initiator", ""),
        ("peer", ""),
    ],
)
def test_run_report_rejects_malformed_values(name: str, value: object) -> None:
    report = RunReport(
        "node-1",
        "node-2",
        "localhost:42",
        42,
        None,
        "completed",
        "match",
        "match",
        0,
        0,
        0,
        0,
        0,
        0.0,
        None,
    ).to_dict()
    report[name] = value
    with pytest.raises(ValueError):
        RunReport.from_dict(report)


def test_partitions_models_round_trip_with_complete_root_bytes() -> None:
    root = bytes(7) + b"\x01" + bytes(16)
    page = PartitionsPage(
        "observer",
        (PartitionRoots(42, (ReplicaRoot("node-2", root),)),),
        41,
        43,
        False,
        65536,
    )

    decoded = PartitionsPage.from_dict(page.to_dict())

    assert decoded == page
    assert decoded.partitions[0].replicas[0].empty is False
    assert decoded.partitions[0].replicas[0].count == 1
    assert (
        PartitionsRequest.from_dict(PartitionsRequest().to_dict())
        == PartitionsRequest()
    )
    assert PartitionRequest.from_dict(
        PartitionRequest(42).to_dict()
    ) == PartitionRequest(42)
    detail = PartitionDetail("observer", page.partitions[0])
    assert PartitionDetail.from_dict(detail.to_dict()) == detail
    assert detail.incomplete is False


@pytest.mark.parametrize(
    "values",
    [
        {"limit": 0},
        {"limit": MAX_PARTITION_PAGE + 1},
        {"cursor": True},
        {"first": 1},
        {"first": 5, "last": 4},
        {"pid": 42},
    ],
)
def test_partitions_request_rejects_invalid_filters(values: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError, ValidationError)):
        PartitionsRequest(**values)


@pytest.mark.parametrize("pid", [True, -1])
def test_partition_request_rejects_invalid_pid(pid: int) -> None:
    with pytest.raises((TypeError, ValueError, ValidationError)):
        PartitionRequest(pid)


def test_partition_detail_derives_incomplete_from_replica_errors() -> None:
    detail = PartitionDetail(
        "observer",
        PartitionRoots(42, (ReplicaRoot("node-2", None, "timeout"),)),
    )

    assert detail.incomplete


def test_bucket_models_round_trip_and_derive_incomplete() -> None:
    cell = bytes(8) + b"\x01" + bytes(15)
    page = BucketListPage(
        "observer",
        42,
        ("node-2", "node-3"),
        (
            BucketEntry(
                18,
                (
                    BucketReplica("node-2", cell),
                    BucketReplica("node-3", None, "timeout"),
                ),
            ),
        ),
        18,
        True,
    )
    detail = BucketDetail("observer", 42, 18, page.buckets[0].replicas)

    assert BucketListPage.from_dict(page.to_dict()) == page
    assert BucketDetail.from_dict(detail.to_dict()) == detail
    assert detail.incomplete
    assert BucketListRequest.from_dict(
        BucketListRequest(42, limit=3, cursor=18).to_dict()
    ) == BucketListRequest(42, limit=3, cursor=18)
    assert BucketRequest.from_dict(BucketRequest(42, 18).to_dict()) == BucketRequest(
        42, 18
    )


@pytest.mark.parametrize(
    "values",
    [
        {"limit": 0},
        {"limit": MAX_BUCKET_PAGE + 1},
        {"cursor": True},
        {"pid": True},
        {"pid": -1},
    ],
)
def test_bucket_list_request_rejects_invalid_values(values: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError, ValidationError)):
        BucketListRequest(**values)


@pytest.mark.parametrize(
    ("cell", "error"),
    [
        (bytes(23), None),
        (bytes(24), "timeout"),
    ],
)
def test_bucket_replica_rejects_ambiguous_observation(
    cell: bytes, error: str | None
) -> None:
    with pytest.raises(ValueError):
        BucketReplica("node-2", cell, error)


def test_bucket_detail_rejects_duplicate_replicas() -> None:
    replicas = (BucketReplica("node-2", None), BucketReplica("node-2", None))

    with pytest.raises(ValueError, match="unique"):
        BucketDetail("observer", 42, 18, replicas)


def test_bucket_list_page_rejects_non_descending_ids() -> None:
    replicas = ("node-2",)
    buckets = (
        BucketEntry(17, (BucketReplica("node-2", None),)),
        BucketEntry(18, (BucketReplica("node-2", None),)),
    )

    with pytest.raises(ValueError, match="descending"):
        BucketListPage("observer", 42, replicas, buckets, None, False)


def test_version_models_round_trip_and_validate_presence() -> None:
    entry = VersionEntry(
        1732900000000,
        1,
        "node-1",
        b"users",
        b"alice",
        (
            VersionReplica("node-2", True),
            VersionReplica("node-3", None, "timeout"),
        ),
    )
    page = VersionsPage(
        "observer",
        42,
        18,
        ("node-2", "node-3"),
        (entry,),
        "cursor",
        True,
    )
    listing = VersionsRequest(42, 18, namespace="users", limit=3)
    detail = VersionRequest(42, 1732900000000, 1, "node-1")

    assert VersionsPage.from_dict(page.to_dict()) == page
    assert VersionsRequest.from_dict(listing.to_dict()) == listing
    assert VersionRequest.from_dict(detail.to_dict()) == detail

    with pytest.raises(ValueError, match="unknown presence"):
        VersionReplica("node-2", None)
    with pytest.raises(ValueError, match="boolean"):
        VersionReplica("node-2", 1)


@pytest.mark.parametrize(
    "values",
    [
        {"limit": 0},
        {"pid": True},
        {"first_wall_ms": -1},
        {"first_wall_ms": 8, "last_wall_ms": 7},
        {"wall_ms": 1 << 64},
    ],
)
def test_version_requests_reject_invalid_bounds(values: dict[str, object]) -> None:
    request_type = VersionRequest if "wall_ms" in values else VersionsRequest
    with pytest.raises((TypeError, ValueError, ValidationError)):
        request_type(**values)


@pytest.mark.parametrize(
    ("root", "error"),
    [
        (None, None),
        (bytes(23), None),
        (bytes(24), "timeout"),
        (bytes(24), "offline"),
    ],
)
def test_replica_root_rejects_ambiguous_or_malformed_observation(
    root: bytes | None, error: str | None
) -> None:
    with pytest.raises(ValueError):
        ReplicaRoot("node-2", root, error)


@pytest.mark.parametrize(
    ("cursor", "partition_count"),
    [(None, 0), (8, 8), (9, 8)],
)
def test_partitions_page_rejects_cursor_outside_partition_count(
    cursor: int | None, partition_count: int
) -> None:
    with pytest.raises(ValueError):
        PartitionsPage("observer", (), cursor, 1, False, partition_count)
