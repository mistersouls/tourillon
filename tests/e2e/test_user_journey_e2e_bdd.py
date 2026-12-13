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
import hashlib
import json
import re
import shutil
import socket
import time
from pathlib import Path

import pytest
from pytest_bdd import given, scenarios, then, when

from tests.e2e.journey import COMMAND_TIMEOUT, Journey, wait_for
from tests.e2e.reporting import export_journey
from tourillon.core.config import StorageConfig
from tourillon.core.partition.partitioner import Partitioner
from tourillon.core.spaces.hashspace import HashSpace
from tourillon.core.storage.local import LocalStore
from tourillon.core.telemetry import build_noop_telemetry
from tourillon.infra.storage.lmdb_storage import LmdbStorageProvider
from tourlib.adapter import MsgPackSerializer
from tourlib.models.version import Address

pytestmark = [pytest.mark.e2e, pytest.mark.tourillon, pytest.mark.tourctl]
scenarios("features/user_journey.feature")


@pytest.fixture
def journey(
    request: pytest.FixtureRequest,
    journey_executables: dict[str, str],
    tmp_path: Path,
):
    root = tmp_path / "portable journey with spaces"
    root.mkdir()
    standalone_tools = {
        name
        for name in journey_executables
        if request.config.getoption(f"--{name}-bin") is not None
    }
    context = Journey(root, journey_executables, standalone_tools)
    failures = request.session.testsfailed
    try:
        yield context
    finally:
        try:
            context.close()
        finally:
            artifacts = request.config.getoption("--journey-artifacts")
            if artifacts is not None:
                report = export_journey(
                    context, Path(artifacts).resolve(), request.node.nodeid
                )
                print(f"E2E report: {report}")
        total = sum(duration for duration, _ in context.durations)
        slowest = max(context.durations, default=(0.0, "none"))
        print(
            f"E2E: {len(context.durations)} CLI commands, {total:.1f}s; "
            f"slowest {slowest[0]:.1f}s {slowest[1]}"
        )
        if request.session.testsfailed == failures:
            wait_for(
                lambda: remove_workspace(root), "released scenario files", timeout=10
            )
        else:
            print(f"Real-process E2E diagnostics: {root}")


def remove_workspace(root: Path) -> bool:
    try:
        shutil.rmtree(root)
    except PermissionError:
        return False
    return True


@given("a generated node and authorized client configuration")
def configured(journey: Journey) -> None:
    journey.generate_ca(journey.ca)
    journey.configure("A")


@given("an authorized single-node database")
def running(journey: Journey) -> None:
    configured(journey)
    node = journey.nodes["A"]
    journey.start(node)
    wait_for(lambda: journey.ready(node), "A ready on both mTLS endpoints", timeout=30)


@when("I explain a typed key through the observer peer address")
def explain_key(journey: Journey) -> None:
    node = journey.nodes["A"]
    result = journey.ctl_result(
        node,
        "explain",
        node.peer,
        "42",
        "--key-type",
        "int",
        "--namespace",
        "users",
        "--json",
    )
    assert result.returncode == 0, result.stdout + result.stderr
    journey.observations["explain"] = json.loads(result.stdout)


@then("the placement identifies the observer and partition")
def explain_result(journey: Journey) -> None:
    result = journey.observations["explain"]
    serializer = MsgPackSerializer()
    address = Address(namespace=serializer.encode("users"), key=serializer.encode(42))
    partitioner = Partitioner(hashspace=HashSpace(bits=128), pshift=17, gshift=2)
    expected = partitioner.pid_for_hash(partitioner.space.hash(address.to_bytes()))
    assert result["observer"] == "A"
    assert result["key"] == 42
    assert result["namespace"] == "users"
    assert result["partition"] == expected
    assert result["preferences"][0]["node_id"] == "A"
    assert result["preferences"][0]["probe"] is None


@when("I list and inspect partition zero through the observer")
def inspect_partition(journey: Journey) -> None:
    node = journey.nodes["A"]
    listing = journey.ctl_result(
        node,
        "ae",
        "partitions",
        node.peer,
        "--all",
        "--limit",
        "1",
    )
    assert listing.returncode == 0, listing.stdout + listing.stderr
    journey.observations["partition-list"] = listing.stdout

    detail = journey.ctl_result(node, "ae", "partition", node.peer, "0")
    assert detail.returncode == 0, detail.stdout + detail.stderr
    journey.observations["partition-detail"] = detail.stdout

    auto_page = journey.ctl_result(
        node,
        "ae",
        "partitions",
        node.peer,
        "--limit",
        "1",
        "--range",
        "0:5000",
    )
    assert auto_page.returncode == 0, auto_page.stdout + auto_page.stderr
    journey.observations["partition-auto-page"] = auto_page.stdout


@then("the partition list includes empty partition zero")
def empty_partition_listed(journey: Journey) -> None:
    output = journey.observations["partition-list"]
    assert re.search(r"^Partition\s+Reference root\s+Replicas$", output, re.MULTILINE)
    assert re.search(r"^0\s+empty\s+", output, re.MULTILINE)


@then("the partition detail reports its single replica as not comparable")
def empty_partition_detail(journey: Journey) -> None:
    output = journey.observations["partition-detail"]
    assert "Result:     not comparable" in output
    assert re.search(r"^Replica\s+Root\s+Vs reference$", output, re.MULTILINE)
    assert re.search(r"^A\s+empty\s+reference$", output, re.MULTILINE)

    auto_page = journey.observations["partition-auto-page"]
    assert "0 partitions displayed · 5,001 scanned" in auto_page
    assert "next cursor" not in auto_page
    assert "Partition scan" not in auto_page
    assert "next cursor" not in auto_page


@when("I list and inspect an empty bucket through the observer")
def inspect_bucket_cells(journey: Journey) -> None:
    node = journey.nodes["A"]
    listing = journey.ctl_result(
        node,
        "ae",
        "buckets",
        node.peer,
        "0",
        "--limit",
        "1",
    )
    assert listing.returncode == 0, listing.stdout + listing.stderr
    journey.observations["bucket-list"] = listing.stdout

    detail = journey.ctl_result(node, "ae", "bucket", node.peer, "0", "0")
    assert detail.returncode == 0, detail.stdout + detail.stderr
    journey.observations["bucket-detail"] = detail.stdout


@then("the bucket list reports no observed buckets")
def empty_bucket_listed(journey: Journey) -> None:
    output = journey.observations["bucket-list"]
    assert "AE buckets · partition: 0" in output
    assert "No buckets observed." in output


@then("the bucket detail reports its single replica as absent")
def empty_bucket_detail(journey: Journey) -> None:
    output = journey.observations["bucket-detail"]
    assert "AE bucket 0 · partition 0" in output
    assert "Result:     absent" in output
    assert re.search(r"^A\s+—\s+reference$", output, re.MULTILINE)


@when("I list and inspect an absent version through the observer")
def inspect_versions(journey: Journey) -> None:
    node = journey.nodes["A"]
    listing = journey.ctl_result(
        node,
        "ae",
        "versions",
        node.peer,
        "0",
        "0",
        "--namespace",
        "users",
    )
    assert listing.returncode == 0, listing.stdout + listing.stderr
    journey.observations["version-list"] = listing.stdout

    detail = journey.ctl_result(node, "ae", "version", node.peer, "0", "0:0:node-1")
    assert detail.returncode == 0, detail.stdout + detail.stderr
    journey.observations["version-detail"] = detail.stdout


@then("the version list reports no observed versions")
def empty_version_listed(journey: Journey) -> None:
    output = journey.observations["version-list"]
    assert "AE versions · partition: 0 · bucket: 0" in output
    assert "No versions observed." in output


@when("I list the first two virtual nodes through the observer")
def list_first_vnodes(journey: Journey) -> None:
    node = journey.nodes["A"]
    result = journey.ctl_result(node, "membership", "vnodes", node.peer, "--limit", "2")
    assert result.returncode == 0, result.stdout + result.stderr
    journey.observations["vnodes"] = result.stdout


@then("the token column shows both complete tokens in ring order")
def verify_vnode_tokens(journey: Journey) -> None:
    node = journey.nodes["A"]
    args = ("membership", "vnodes", node.peer, "--limit", "1", "--json")
    first = journey.ctl(node, *args)
    assert first["observer"] == node.name and first["cursor"] == 1
    second = journey.ctl(node, *args, "--cursor", str(first["cursor"]))
    expected = [page["vnodes"][0]["token"] for page in (first, second)]
    tokens = re.findall(
        r"^(0x[0-9a-f]{32})\s+", journey.observations["vnodes"], re.MULTILINE
    )
    assert tokens == expected and len(tokens) == 2
    assert int(tokens[0], 16) < int(tokens[1], 16)


@then("the version detail reports no matching versions")
def empty_version_detail(journey: Journey) -> None:
    output = journey.observations["version-detail"]
    assert "AE version · partition: 0 · bucket: 0" in output
    assert "No matching versions observed." in output


@given("reference data written before any other node joins")
def references(journey: Journey) -> None:
    for index in range(12):
        key, value = f"reference-{index}", f"before-join-{index}"
        journey.put(journey.nodes["A"], key, value)
        journey.references[key] = value
    journey.observations["initial-ring"] = journey.status(journey.nodes["A"])["ring"]


@when("I configure and start node B and request that it join node A")
def join(journey: Journey) -> None:
    a = journey.nodes["A"]
    b = journey.configure("B", seed=a.peer)
    journey.start(b)
    wait_for(lambda: journey.probe(b, "peer"), "B peer endpoint", timeout=30)
    result = journey.ctl_result(b, "node", "join", b.peer, "--seeds", a.peer)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Join requested" in result.stdout and "pending" in result.stdout
    assert f"tourctl node status {b.peer}" in result.stdout


def membership_snapshot(journey: Journey) -> tuple:
    reports = [journey.status(node) for node in journey.nodes.values()]
    for report in reports:
        ring = report["ring"]
        assert report["phase"] == "READY"
        assert report["gossip"]["members"] == len(journey.nodes)
        # The replication factor exceeds the node count: each node holds the grid.
        assert ring["replicated_partitions"] == ring["total_partitions"]
    return tuple(
        (report["node_id"], report["epoch"], report["ring"]["vnode_ranges"])
        for report in reports
    )


@then("both nodes converge to the same stable ready membership")
def converged(journey: Journey) -> None:
    previous = None
    stable = 0

    def settled() -> bool:
        nonlocal previous, stable
        current = membership_snapshot(journey)
        stable = stable + 1 if current == previous else 1
        previous = current
        return stable >= 3

    wait_for(settled, "identical READY membership on A and B for three observations")
    for node in journey.nodes.values():
        assert journey.ready(node)


@then("I can page through both members from the observer of my choice")
def page_members(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]

    for observer in (a, b):
        args = ("node", "list", observer.peer, "--limit", "1", "--json")
        first = journey.ctl(a, *args)
        assert first["cursor"] == a.name
        last = journey.ctl(a, *args, "--cursor", first["cursor"])
        assert last["cursor"] is None
        assert first["observer"] == last["observer"] == observer.name

        for page, node in ((first, a), (last, b)):
            (member,) = page["members"]
            assert (member["node_id"], member["address"], member["phase"]) == (
                node.name,
                node.peer,
                "READY",
            )
            assert (member["probe"] is None) == (node == observer)
            assert member["epoch"] >= 0


@then("comparing the two peer addresses reports matching membership")
def compare_membership(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    report = journey.ctl(a, "membership", "diff", b.peer, a.peer, "--json")

    assert report["addresses"] == [b.peer, a.peer]
    assert report["observers"] == [b.name, a.name]
    assert report["status"] == "match"
    assert report["differences"] == [] and report["cursor"] is None


@when("I start a second node without joining the first")
def start_independent_observer(journey: Journey) -> None:
    b = journey.configure("B")
    journey.start(b)
    wait_for(lambda: journey.ready(b), "independent node B ready", timeout=30)


@then("comparing their peer addresses pages through their distinct members")
def distinct_memberships(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    args = ("membership", "diff", a.peer, b.peer, "--limit", "1", "--json")
    first = journey.ctl(a, *args)
    last = journey.ctl(a, *args, "--cursor", first["cursor"])

    assert last["cursor"] is None
    for page, node, left, right in (
        (first, a, "present", "absent"),
        (last, b, "absent", "present"),
    ):
        assert page["status"] == "different"
        assert page["differences"] == [
            {"node_id": node.name, "field": "member", "left": left, "right": right}
        ]


@then("comparison with a stopped observer reports an incomplete result")
def unavailable_membership(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    journey.stop(b)
    result = journey.ctl_result(a, "membership", "diff", a.peer, b.peer, "--json")

    assert result.returncode != 0
    report = json.loads(result.stderr)
    assert report["status"] == "incomplete" and report["address"] == b.peer
    assert report["differences"] == []


@then("I can synchronize their membership from either explicit address")
def sync_explicit_addresses(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    # The configured client points at A, but B must initiate the first exchange.
    report = journey.ctl(a, "membership", "sync", b.peer, a.peer, "--json")
    assert report["local"] == b.name and report["peer"] == a.name
    assert report["exchange"] == "completed" and report["verification"] == "matching"
    assert report["local_updates"] == report["peer_updates"] == 1

    diff = journey.ctl(a, "membership", "diff", a.peer, b.peer, "--json")
    assert diff["status"] == "match"
    repeat = journey.ctl(b, "membership", "sync", a.peer, b.peer, "--json")
    assert repeat["verification"] == "matching"
    assert repeat["local_updates"] == repeat["peer_updates"] == 0


def partition_id(key: str, shift: int) -> int:
    serializer = MsgPackSerializer()
    address = Address(
        key=serializer.encode(key), namespace=serializer.encode("journey")
    )
    token = int.from_bytes(
        hashlib.md5(address.to_bytes(), usedforsecurity=False).digest(), "big"
    )
    return token >> (128 - shift)


@then("I can reconcile a partition and a bucket from either explicit address")
def run_explicit_ae(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]

    for initiator, peer, options in ((b, a, ()), (a, b, ("--bucket", "0"))):
        report = journey.ctl(
            a, "ae", "run", initiator.peer, peer.peer, "0", *options, "--json"
        )
        assert (report["initiator"], report["peer"]) == (initiator.name, peer.name)
        assert report["address"] == peer.peer and report["pid"] == 0
        assert report["bucket"] == (0 if options else None)
        assert (report["result"], report["before"], report["after"]) == (
            "completed",
            "match",
            "match",
        )
        assert report["pulled"] == report["pushed"] == report["scanned"] == 0


@then("targeted anti-entropy rejects identical nodes and reports an unavailable peer")
def unavailable_explicit_ae(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    result = journey.ctl_result(a, "ae", "run", a.peer, a.peer, "0", "--json")
    assert result.returncode != 0
    same = json.loads(result.stderr)
    assert same["result"] == "failed" and "distinct" in same["error"]

    journey.stop(b)
    result = journey.ctl_result(a, "ae", "run", a.peer, b.peer, "0", "--json")
    assert result.returncode != 0
    report = json.loads(result.stderr)
    assert report["result"] == "failed" and report["error"]
    assert report["pulled"] == report["pushed"] == 0


def replicates(ring: dict, pid: int) -> bool:
    return any(first <= pid <= last for first, last in ring["pid_ranges"])


@then("pre-join data including transferred partitions is readable through both nodes")
def transferred(journey: Journey) -> None:
    ring = journey.status(journey.nodes["B"])["ring"]
    initial = journey.observations["initial-ring"]
    assert initial["replicated_partitions"] == initial["total_partitions"]
    shift = ring["total_partitions"].bit_length() - 1
    moved = [
        key for key in journey.references if replicates(ring, partition_id(key, shift))
    ]
    assert (
        moved
    ), "Reference data must include a partition actually transferred from A to B"
    for node in journey.nodes.values():
        for key, value in journey.references.items():
            journey.check(node, key, value)


@when("I write through B, update through A and delete through B")
def mutate(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    journey.put(b, "written-through-B", "new")
    journey.check(a, "written-through-B", "new")
    journey.put(a, "reference-0", "updated")
    for node in (a, b):
        journey.check(node, "reference-0", "updated")
    tombstone = journey.kv(b, "delete", "reference-1")
    assert tombstone["address"] == {"key": "reference-1", "namespace": "journey"}
    journey.references["reference-0"] = "updated"
    journey.references["reference-1"] = None
    journey.references["written-through-B"] = "new"


@then("both nodes return the exact surviving values and no deleted value")
def surviving(journey: Journey) -> None:
    for node in journey.nodes.values():
        for key, value in journey.references.items():
            journey.check(node, key, value)


@when("I overwrite the same key five times alternating between A and B")
def overwrite(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    written = []
    for index in range(5):
        node = a if index % 2 == 0 else b
        version = journey.put(node, "overwritten", f"revision-{index}")
        ts = version["meta"]["ts"]
        written.append((ts["wall_ms"], ts["counter"], ts["node_id"]))
    journey.observations["overwrites"] = written


@then("both nodes return the last overwrite")
def last_overwrite(journey: Journey) -> None:
    for node in journey.nodes.values():
        journey.check(node, "overwritten", "revision-4")


async def stored_versions(data_dir: Path, address: Address) -> tuple[list, object]:
    partitioner = Partitioner(hashspace=HashSpace(bits=128), pshift=17, gshift=2)
    storage = LmdbStorageProvider().create(
        StorageConfig(data_dir=str(data_dir), group_size="8Mi")
    )
    try:
        local = LocalStore(storage, partitioner, build_noop_telemetry())
        keys = [key for key in await local.keys() if key.address == address]
        assert keys, f"no stored version of {address} in {data_dir}"
        pid = keys[0].pid.value
        roots = await local.roots([pid])
        return sorted(
            (k.ts.wall_ms, k.ts.counter, k.ts.node_id) for k in keys
        ), roots.get(pid)
    finally:
        await storage.close()


@then("after stopping both nodes each replica stores the same two newest versions")
def bounded_history(journey: Journey) -> None:
    for node in journey.nodes.values():
        journey.stop(node)
    serializer = MsgPackSerializer()
    address = Address(
        key=serializer.encode("overwritten"), namespace=serializer.encode("journey")
    )
    expected = sorted(journey.observations["overwrites"])[-2:]
    observed = [
        asyncio.run(stored_versions(journey.root / f"data-{name}", address))
        for name in journey.nodes
    ]
    for versions, _ in observed:
        assert versions == expected, versions
    assert observed[0][1] == observed[1][1], observed


@given("a surviving value and a deleted value")
def persisted_values(journey: Journey) -> None:
    a = journey.nodes["A"]
    journey.put(a, "survivor", "durable")
    journey.put(a, "deleted", "must not return")
    journey.kv(a, "delete", "deleted")
    journey.check(a, "deleted", None)
    journey.observations["identity"] = journey.status(a)


def configure_immediate_handoff(path: Path) -> None:
    config = path.read_text(encoding="utf-8")
    assert "grace = 120.0" in config
    path.write_text(config.replace("grace = 120.0", "grace = 0.0"), encoding="utf-8")


@given("two ready nodes configured for immediate handoff")
def ready_nodes_for_drain(journey: Journey) -> None:
    configured(journey)
    a = journey.nodes["A"]
    configure_immediate_handoff(a.config)
    journey.start(a)
    wait_for(lambda: journey.ready(a), "A ready", timeout=30)
    b = journey.configure("B", seed=a.peer)
    configure_immediate_handoff(b.config)
    journey.start(b)
    wait_for(lambda: journey.probe(b, "peer"), "B peer endpoint", timeout=30)
    result = journey.ctl_result(
        b, "node", "join", b.peer, "--seeds", a.peer, "--wait", limit=120
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.splitlines() == [
        f"Join requested · {b.peer}",
        "  Phase          JOINING",
        "  Membership     bootstrap completed",
        "  Replica AE     sync-in in progress",
        "  Replica AE     sync-in completed · 0B received",
        "  Phase          READY",
        "Join completed · B",
    ]
    converged(journey)


@given("a value written through the node to drain")
def value_before_drain(journey: Journey) -> None:
    journey.put(journey.nodes["B"], "drain-key", "survives")


@when("I request the drain of that node and follow it until completion")
def request_drain(journey: Journey) -> None:
    b = journey.nodes["B"]
    result = journey.ctl_result(b, "node", "drain", b.peer, "--wait", limit=120)
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    assert lines[:3] == [
        f"Drain requested · {b.peer}",
        "  Phase          DRAINING",
        "  Replica AE     sync-out in progress",
    ]
    assert re.fullmatch(
        r"  Replica AE     sync-out completed · "
        r"\d+(?:\.\d+)?(?:B|KiB|MiB|GiB|TiB|PiB) sent",
        lines[3],
    )
    assert lines[4:] == [
        "  Phase          IDLE",
        "Drain completed · B",
    ]


@then("the drained node becomes idle and the other node retains the value")
def drain_complete(journey: Journey) -> None:
    a, b = journey.nodes["A"], journey.nodes["B"]
    wait_for(
        lambda: journey.status(b)["phase"] == "IDLE",
        "B drain reaches IDLE",
        timeout=120,
    )
    journey.stop(b)
    wait_for(lambda: journey.check(a, "drain-key", "survives"), "data remains on A")


@when("I request the only node to drain")
def request_single_node_drain(journey: Journey) -> None:
    node = journey.nodes["A"]
    result = journey.ctl_result(node, "node", "drain", node.peer, "--wait")
    assert result.returncode != 0
    assert "Cannot drain without another node" in result.stderr


@then("the drain is rejected and the node stays ready")
def single_node_stays_ready(journey: Journey) -> None:
    assert journey.ready(journey.nodes["A"])


@when("I stop and restart the node using the same configuration and storage")
def restart(journey: Journey) -> None:
    a = journey.nodes["A"]
    journey.stop(a)
    assert a.process.poll() is not None
    journey.start(a)
    wait_for(lambda: journey.ready(a), "restarted A ready", timeout=30)


@then("the node retains its identity, ring tokens, surviving value and deletion")
def retained(journey: Journey) -> None:
    a = journey.nodes["A"]
    before, after = journey.observations["identity"], journey.status(a)
    assert after["node_id"] == before["node_id"] == "A"
    assert (after["phase"], after["epoch"]) == ("READY", before["epoch"])
    assert after["ring"] == before["ring"]
    journey.check(a, "survivor", "durable")
    journey.check(a, "deleted", None)


@when("I write explicit string, Unicode, integer, boolean, JSON and binary file values")
def typed(journey: Journey) -> None:
    binary = bytes(range(256)) + b"\x00\xff\r\n" * 64
    file = journey.root / "payload.bin"
    file.write_bytes(binary)
    cases = [
        ("string", "001", "str", "001"),
        (
            "literal",
            "[bold]literal[/bold] :smile:",
            "str",
            "[bold]literal[/bold] :smile:",
        ),
        ("unicode", "Bonjour 世界 👋 é", "str", "Bonjour 世界 👋 é"),
        ("integer", "42", "int", 42),
        ("boolean", "false", "bool", False),
        (
            "json",
            '{"nested":[1,true,null,"é"]}',
            "json",
            {"nested": [1, True, None, "é"]},
        ),
        (
            "binary",
            f"@{file}",
            "bytes",
            {"type": "bytes", "base64": base64.b64encode(binary).decode("ascii")},
        ),
    ]
    for key, raw, kind, expected in cases:
        journey.put(journey.nodes["A"], key, raw, kind=kind, expected=expected)
        journey.references[key] = expected
    journey.observations["binary"] = binary


@then("every typed value is returned exactly with its original type")
def typed_exact(journey: Journey) -> None:
    for key, expected in journey.references.items():
        version = journey.check(journey.nodes["A"], key, expected)
        if key == "binary":
            assert (
                base64.b64decode(version["data"]["base64"], validate=True)
                == journey.observations["binary"]
            )


@when("I write the same key in two namespaces and delete it from one")
def namespaces(journey: Journey) -> None:
    a = journey.nodes["A"]
    journey.put(a, "shared", "first", namespace="tenant-one")
    journey.put(a, "shared", "second", namespace="tenant-two")
    journey.check(a, "shared", "first", namespace="tenant-one")
    journey.check(a, "shared", "second", namespace="tenant-two")
    journey.kv(a, "delete", "shared", namespace="tenant-one")


@then("only that namespace loses its value and the default namespace stays empty")
def isolated(journey: Journey) -> None:
    a = journey.nodes["A"]
    journey.check(a, "shared", None, namespace="tenant-one")
    journey.check(a, "shared", "second", namespace="tenant-two")
    journey.check(a, "shared", None, namespace="default")


@when("I write a value demanding more replicas than the database holds")
def under_replicated(journey: Journey) -> None:
    journey.observations["under-replicated"] = journey.ctl_result(
        journey.nodes["A"],
        "put",
        "fragile",
        "kept",
        "--namespace",
        "journey",
        "--namespace-type",
        "str",
        "--value-type",
        "str",
        "-w",
        "2",
    )


@when("I write with a quorum above the configured replication factor")
def impossible_quorum(journey: Journey) -> None:
    journey.observations["invalid-quorum"] = journey.ctl_result(
        journey.nodes["A"],
        "put",
        "impossible",
        "not-written",
        "--namespace",
        "journey",
        "--namespace-type",
        "str",
        "--value-type",
        "str",
        "-w",
        "4",
    )


@then("the write is rejected before the value is created")
def impossible_quorum_rejected(journey: Journey) -> None:
    result = journey.observations["invalid-quorum"]
    output = result.stdout + result.stderr

    assert result.returncode != 0
    assert "quorum 4 is out of range [1, 3]" in output
    journey.check(journey.nodes["A"], "impossible", None)


@then("the write fails but the value is readable and the handle resumes it")
def resumed(journey: Journey) -> None:
    node = journey.nodes["A"]
    result = journey.observations["under-replicated"]
    assert result.returncode != 0
    output = result.stdout + result.stderr
    match = re.search(r"tourctl repair (\S+)", output)
    assert match is not None, output

    # The write is never rolled back: the quorum it asked for was not reached,
    # the version it produced still exists.
    journey.check(node, "fragile", "kept")

    outcome = journey.ctl(node, "repair", match.group(1), "--json")
    assert outcome == {
        "issue": "already_durable",
        "replicas": 1,
        "token": match.group(1),
    }, outcome


@when("I start the node with an invalid configuration")
def invalid(journey: Journey) -> None:
    node = journey.nodes["A"]
    original = node.config.read_text(encoding="utf-8")
    assert node.peer in original
    node.config.write_text(
        original.replace(node.peer, "invalid-bind"), encoding="utf-8"
    )
    journey.start(node)
    journey.observations["invalid-exit"] = node.process.wait(timeout=COMMAND_TIMEOUT)


@then("startup fails explicitly and neither endpoint remains listening")
def invalid_failed(journey: Journey) -> None:
    node = journey.nodes["A"]
    assert journey.observations["invalid-exit"] != 0
    logs = "\n".join(
        p.read_text(encoding="utf-8") for p in journey.root.glob("A-*-stderr.log")
    )
    assert "invalid" in logs.lower(), logs
    for address in (node.client, node.peer):
        host, port = address.split(":")
        with socket.socket() as connection:
            connection.settimeout(1)
            assert connection.connect_ex((host, int(port))) != 0
    assert node.process.poll() is not None


@when("I probe the configured node without starting it")
def unreachable(journey: Journey) -> None:
    started = time.monotonic()
    journey.observations["unreachable"] = journey.ctl_result(
        journey.nodes["A"], "probe", "ping", "client"
    )
    journey.observations["elapsed"] = time.monotonic() - started


@then("the command fails within its deadline with an unreachable-node error")
def unreachable_failed(journey: Journey) -> None:
    result = journey.observations["unreachable"]
    assert result.returncode != 0
    assert journey.observations["elapsed"] < COMMAND_TIMEOUT
    assert any(
        word in (result.stdout + result.stderr).lower()
        for word in ("refused", "unable to reach", "unreachable")
    )


@given("a client that trusts the server but is signed by a different authority")
def untrusted(journey: Journey) -> None:
    ca = journey.root / "other-ca"
    journey.generate_ca(ca)
    rogue = journey.client_config(journey.nodes["A"], "untrusted", ca)
    journey.observations["untrusted-config"] = rogue
    # Change only the server trust anchor; retain the other CA's client key/cert.
    trusted_ca = base64.b64encode((journey.ca / "ca-cert.pem").read_bytes()).decode(
        "ascii"
    )
    wrong_ca = base64.b64encode((ca / "ca-cert.pem").read_bytes()).decode("ascii")
    text = rogue.read_text(encoding="utf-8")
    assert wrong_ca in text
    rogue.write_text(text.replace(wrong_ca, trusted_ca), encoding="utf-8")


@when("the untrusted client probes both endpoints")
def rejected_requests(journey: Journey) -> None:
    rogue = journey.observations["untrusted-config"]
    journey.observations["rejections"] = [
        journey.ctl_result(journey.nodes["A"], "probe", "ping", endpoint, config=rogue)
        for endpoint in ("client", "peer")
    ]


@then("both requests fail and the authorized client can still use the database")
def rejected(journey: Journey) -> None:
    for result in journey.observations["rejections"]:
        assert result.returncode != 0
        output = (result.stdout + result.stderr).lower()
        assert any(
            word in output
            for word in ("tls", "ssl", "certificate", "connection", "closed")
        ), output
    a = journey.nodes["A"]
    assert journey.ready(a)
    journey.put(a, "authorized", "still works")
    journey.check(a, "authorized", "still works")
