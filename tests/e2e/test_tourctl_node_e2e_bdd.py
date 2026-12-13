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

import os
import re
import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest
from pytest_bdd import given, parsers, scenario, then, when

pytestmark = [pytest.mark.tourillon, pytest.mark.e2e]

COMMAND_TIMEOUT_SECONDS = 30
STARTUP_TIMEOUT_SECONDS = 30.0
TERMINATION_TIMEOUT_SECONDS = 10


def _closed_local_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


@pytest.fixture
def node_command_context(tmp_path: Path) -> dict[str, object]:
    tourillon_cli = shutil.which("tourillon")
    tourctl_cli = shutil.which("tourctl")
    if tourillon_cli is None:
        pytest.skip("`tourillon` command is not available in PATH")
    if tourctl_cli is None:
        pytest.skip("`tourctl` command is not available in PATH")

    context = {
        "output_dir": tmp_path,
        "tourillon_cli": tourillon_cli,
        "tourctl_cli": tourctl_cli,
        "result": None,
        "node_process": None,
        "node_log": None,
        "node_id": None,
        "client_port": None,
        "peer_port": None,
        "tourconf_path": None,
    }
    yield context

    process = context["node_process"]
    if isinstance(process, subprocess.Popen) and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=TERMINATION_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=TERMINATION_TIMEOUT_SECONDS)
    log = context["node_log"]
    if log is not None:
        log.close()


@scenario(
    "features/tourillon_tourctl_node.feature", "Display help for tourctl node status"
)
def test_tourctl_node_status_help_e2e() -> None:
    pass


@scenario(
    "features/tourillon_tourctl_node.feature", "Display help for tourctl node join"
)
def test_tourctl_node_join_help_e2e() -> None:
    pass


@scenario(
    "features/tourillon_tourctl_node.feature",
    "Start a node with tourillon and report its status with tourctl",
)
def test_tourillon_start_and_tourctl_node_status_success_e2e() -> None:
    pass


@scenario(
    "features/tourillon_tourctl_node.feature",
    "Inspect a node identity with tourctl",
)
def test_tourctl_node_info_success_e2e() -> None:
    pass


@scenario(
    "features/tourillon_tourctl_node.feature",
    "A node waiting for a join reports its idle status",
)
def test_tourillon_idle_node_reports_status_e2e() -> None:
    pass


@scenario(
    "features/tourillon_tourctl_node.feature",
    "A ready node rejects a repeated join",
)
def test_tourillon_ready_node_rejects_join_e2e() -> None:
    pass


@given("a CA has been generated for tourctl node commands")
def given_generated_ca(node_command_context: dict[str, object]) -> None:
    output_dir = node_command_context["output_dir"]
    tourillon_cli = node_command_context["tourillon_cli"]
    assert isinstance(output_dir, Path)
    assert isinstance(tourillon_cli, str)

    subprocess.run(
        [
            tourillon_cli,
            "config",
            "ca",
            "--output-dir",
            str(output_dir),
            "--common-name",
            "tourillon-node-bdd-ca",
            "--organization",
            "Tourillon BDD",
            "--country",
            "FR",
            "--validity-days",
            "5",
            "--key-size",
            "2048",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@given("node and client configs have been generated for a running node command target")
def given_running_node_target_configs(node_command_context: dict[str, object]) -> None:
    output_dir = node_command_context["output_dir"]
    tourillon_cli = node_command_context["tourillon_cli"]
    assert isinstance(output_dir, Path)
    assert isinstance(tourillon_cli, str)

    node_id = "node-ctl-bdd"
    client_port = _closed_local_port()
    peer_port = _closed_local_port()
    node_config_path = output_dir / "node.toml"
    tourconf_path = output_dir / "tourconf.toml"
    data_dir = output_dir / "data"

    subprocess.run(
        [
            tourillon_cli,
            "config",
            "node",
            node_id,
            str(data_dir),
            "8Mi",
            str(output_dir / "ca-cert.pem"),
            str(output_dir / "ca-key.pem"),
            "--output-file",
            str(node_config_path),
            "--client-bind",
            f"127.0.0.1:{client_port}",
            "--peer-bind",
            f"127.0.0.1:{peer_port}",
            "--peer-advertise",
            f"127.0.0.1:{peer_port}",
            "--validity-days",
            "5",
            "--key-size",
            "2048",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )

    subprocess.run(
        [
            tourillon_cli,
            "config",
            "client",
            "--output-file",
            str(tourconf_path),
            "--ca-cert",
            str(output_dir / "ca-cert.pem"),
            "--ca-key",
            str(output_dir / "ca-key.pem"),
            "--common-name",
            "tourctl-node-bdd",
            "--client-address",
            f"127.0.0.1:{client_port}",
            "--peer-address",
            f"127.0.0.1:{peer_port}",
            "--validity-days",
            "5",
            "--key-size",
            "2048",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )

    node_command_context["node_config_path"] = node_config_path
    node_command_context["node_id"] = node_id
    node_command_context["client_port"] = client_port
    node_command_context["peer_port"] = peer_port
    node_command_context["tourconf_path"] = tourconf_path


@given("a tourillon node is running for node commands")
def given_running_node_for_node_commands(
    node_command_context: dict[str, object],
) -> None:
    _start_node(node_command_context)
    # The client listener opens only once the node is READY.
    _wait_for_port(node_command_context, "client_port")


@given("a tourillon node is waiting for a join")
def given_node_waiting_for_join(node_command_context: dict[str, object]) -> None:
    _start_node(node_command_context, "--seeds", "127.0.0.1:65535")


def _start_node(node_command_context: dict[str, object], *extra: str) -> None:
    tourillon_cli = node_command_context["tourillon_cli"]
    node_config_path = node_command_context["node_config_path"]
    assert isinstance(tourillon_cli, str)
    assert isinstance(node_config_path, Path)

    output_dir = node_command_context["output_dir"]
    assert isinstance(output_dir, Path)
    log = (output_dir / "node.log").open("w", encoding="utf-8")
    node_command_context["node_log"] = log
    node_command_context["node_process"] = subprocess.Popen(
        [tourillon_cli, "node", "start", str(node_config_path), *extra],
        stdout=log,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    _wait_for_port(node_command_context, "peer_port")


def _wait_for_port(node_command_context: dict[str, object], key: str) -> None:
    process = node_command_context["node_process"]
    port = node_command_context[key]
    output_dir = node_command_context["output_dir"]
    assert isinstance(process, subprocess.Popen)
    assert isinstance(port, int)
    assert isinstance(output_dir, Path)

    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stderr = (output_dir / "node.log").read_text(
                encoding="utf-8", errors="replace"
            )
            raise AssertionError(
                f"tourillon node exited before node commands: {stderr}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)

    raise AssertionError(f"tourillon {key} listener did not become ready in time")


@when("I request help for the tourctl node status command")
def when_request_node_status_help(node_command_context: dict[str, object]) -> None:
    tourctl_cli = node_command_context["tourctl_cli"]
    assert isinstance(tourctl_cli, str)
    node_command_context["result"] = subprocess.run(
        [tourctl_cli, "node", "status", "--help"],
        capture_output=True,
        text=True,
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@when("I request help for the tourctl node join command")
def when_request_node_join_help(node_command_context: dict[str, object]) -> None:
    tourctl_cli = node_command_context["tourctl_cli"]
    assert isinstance(tourctl_cli, str)
    node_command_context["result"] = subprocess.run(
        [tourctl_cli, "node", "join", "--help"],
        capture_output=True,
        text=True,
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@when("I run the tourctl node status command against peer endpoint")
def when_run_node_status(node_command_context: dict[str, object]) -> None:
    tourctl_cli = node_command_context["tourctl_cli"]
    peer_port = node_command_context["peer_port"]
    tourconf_path = node_command_context["tourconf_path"]
    assert isinstance(tourctl_cli, str)
    assert isinstance(peer_port, int)
    assert isinstance(tourconf_path, Path)
    node_command_context["result"] = subprocess.run(
        [
            tourctl_cli,
            "node",
            "status",
            f"127.0.0.1:{peer_port}",
            "--tourconf",
            str(tourconf_path),
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONIOENCODING": "utf-8", "NO_COLOR": "1"},
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@when("I run the tourctl node info command against peer endpoint")
def when_run_node_info(node_command_context: dict[str, object]) -> None:
    tourctl_cli = node_command_context["tourctl_cli"]
    peer_port = node_command_context["peer_port"]
    tourconf_path = node_command_context["tourconf_path"]
    assert isinstance(tourctl_cli, str)
    assert isinstance(peer_port, int)
    assert isinstance(tourconf_path, Path)
    node_command_context["result"] = subprocess.run(
        [
            tourctl_cli,
            "node",
            "info",
            f"127.0.0.1:{peer_port}",
            "--tourconf",
            str(tourconf_path),
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONIOENCODING": "utf-8", "NO_COLOR": "1"},
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@when("I run the tourctl node join command against peer endpoint")
def when_run_node_join(node_command_context: dict[str, object]) -> None:
    tourctl_cli = node_command_context["tourctl_cli"]
    peer_port = node_command_context["peer_port"]
    tourconf_path = node_command_context["tourconf_path"]
    assert isinstance(tourctl_cli, str)
    assert isinstance(peer_port, int)
    assert isinstance(tourconf_path, Path)
    node_command_context["result"] = subprocess.run(
        [
            tourctl_cli,
            "node",
            "join",
            f"127.0.0.1:{peer_port}",
            "--seeds",
            "127.0.0.1:65535",
            "--tourconf",
            str(tourconf_path),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


@then("the node command returns help text")
def then_node_command_returns_help(node_command_context: dict[str, object]) -> None:
    result = node_command_context["result"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert result.returncode == 0
    assert "usage:" in result.stdout.lower()


@then("the node status command exits with zero code")
def then_node_status_succeeds(node_command_context: dict[str, object]) -> None:
    result = node_command_context["result"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert result.returncode == 0, result.stdout + result.stderr


@then("the node info command exits with zero code")
def then_node_info_succeeds(node_command_context: dict[str, object]) -> None:
    result = node_command_context["result"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert result.returncode == 0, result.stdout + result.stderr


@then("the node info output reports the running node")
def then_node_info_reports_identity(node_command_context: dict[str, object]) -> None:
    result = node_command_context["result"]
    node_id = node_command_context["node_id"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert isinstance(node_id, str)
    assert result.stdout.startswith("Node info\n")
    assert re.search(rf"^  Node ID +{re.escape(node_id)}$", result.stdout, re.MULTILINE)
    assert re.search(r"^  Phase +READY$", result.stdout, re.MULTILINE)


@then(
    parsers.parse('the node status output reports the running node in phase "{phase}"')
)
def then_node_status_reports_node(
    node_command_context: dict[str, object], phase: str
) -> None:
    result = node_command_context["result"]
    node_id = node_command_context["node_id"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert isinstance(node_id, str)
    output = result.stdout
    assert output.startswith("Node status · observed at ")
    assert re.search(rf"^  Node ID +{re.escape(node_id)}$", output, re.MULTILINE)
    assert re.search(rf"^  Phase +{phase}$", output, re.MULTILINE)
    for section in ("Identity", "Ring", "Membership · local view"):
        assert f"\n{section}\n" in output
    assert "\nReplica anti-entropy\n" in output


@then("the node join command rejects the ready node")
def then_node_join_rejected(node_command_context: dict[str, object]) -> None:
    result = node_command_context["result"]
    assert isinstance(result, subprocess.CompletedProcess)
    assert result.returncode != 0
    assert "Cannot join node in phase 'ready'" in result.stderr
