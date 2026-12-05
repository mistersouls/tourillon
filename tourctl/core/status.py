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

from datetime import UTC, datetime
from pathlib import Path

from tourclient import StatusService
from tourctl.core.error import STATUS_ERROR_PROFILE, handle_error, raise_user_error
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json
from tourlib.models.status import Failure, NodeStatus
from tourlib.utils.format import human_bytes

STATUS_LABEL_WIDTH = 20
_RANGE_LABEL_WIDTH = 24


async def _fetch_status(
    address: str,
    tourconf: str | Path | None,
    context_name: str | None,
) -> NodeStatus:
    async with peer_service("status", address, tourconf, context_name) as service:
        assert isinstance(service, StatusService)
        return await service.status()


async def node_status(
    address: str,
    *,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    """Report the state of one node, as human-readable text or JSON."""
    try:
        report = await _fetch_status(address, tourconf, context_name)
    except Exception as exc:
        raise_user_error(handle_error(exc, context_name, STATUS_ERROR_PROFILE))

    if as_json:
        return render_json(report.to_dict())

    return render_status(report)


def render_status(report: NodeStatus) -> str:
    lines = [
        f"Node status · observed at {_time(report.observed_at)}",
        "",
        *_identity(report),
        "",
        *_ring(report),
        "",
        *_membership(report),
        "",
        *_replica(report),
    ]
    return "\n".join(lines)


def _row(label: str, value: object) -> str:
    return f"  {label:<{STATUS_LABEL_WIDTH}}{value}"


def _time(value: str) -> str:
    moment = datetime.fromisoformat(value)

    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)

    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _failure(failure: Failure | None) -> str:
    if failure is None:
        return "none recorded"

    return f"{failure.message} · {_time(failure.at)}"


def _identity(report: NodeStatus) -> list[str]:
    return [
        "Identity",
        _row("Node ID", report.node_id),
        _row("Address", report.address),
        _row("Phase", report.phase),
        _row("Epoch", report.epoch),
    ]


def _ring(report: NodeStatus) -> list[str]:
    ring = report.ring
    noun = "interval" if len(ring.pid_ranges) == 1 else "intervals"
    lines = [
        "Ring",
        _row("Partitions", f"{ring.total_partitions:,}"),
        _row(
            "Replicated",
            f"{ring.replicated_partitions:,} · {ring.replicated_percent:.1f}%",
        ),
        _row("Vnode ranges", ring.vnode_ranges),
        _row("Replica pids", f"{len(ring.pid_ranges)} {noun}"),
    ]

    for first, last in ring.pid_ranges:
        span = f"{first:,} – {last:,}"
        count = last - first + 1
        unit = "partition" if count == 1 else "partitions"
        lines.append(f"    {span:<{_RANGE_LABEL_WIDTH}}{count:,} {unit}")

    return lines


def _loop(running: bool) -> str:
    return "running" if running else "stopped"


def _membership(report: NodeStatus) -> list[str]:
    gossip = report.gossip
    last_ae_at = "none" if gossip.last_ae_at is None else _time(gossip.last_ae_at)

    return [
        "Membership · local view",
        _row("Members", gossip.members),
        _row("Gossip hot loop", _loop(gossip.hot_running)),
        _row("Gossip AE loop", _loop(gossip.ae_running)),
        _row("AE cycles", gossip.ae_cycles),
        _row("AE divergences", gossip.ae_diverged),
        _row("Last AE peer", gossip.last_ae_peer or "none"),
        _row("Last AE at", last_ae_at),
        _row(
            "Bootstrap",
            f"{gossip.bootstrap_ok} successful · {gossip.bootstrap_err} failed",
        ),
        _row("Last hot failure", _failure(gossip.last_hot_failure)),
        _row("Last AE failure", _failure(gossip.last_ae_failure)),
        _row("Last stop failure", _failure(gossip.last_stop_failure)),
    ]


def _replica(report: NodeStatus) -> list[str]:
    replica = report.replica

    return [
        "Replica anti-entropy",
        _row("Delivery loop", _loop(replica.delivery_running)),
        _row("Sweep loop", _loop(replica.sweep_running)),
        _row("Replica view", "available" if replica.view_available else "unavailable"),
        _row("Admission", "open" if replica.admission_open else "closed"),
        _row("Sweeps completed", replica.sweeps),
        _row("Sessions", replica.sessions),
        _row("Divergences", replica.diverged),
        _row(
            "Pulled",
            f"{replica.pulled_versions:,} versions · "
            f"{human_bytes(replica.pulled_bytes)}",
        ),
        _row(
            "Pushed",
            f"{replica.pushed_versions:,} versions · "
            f"{human_bytes(replica.pushed_bytes)}",
        ),
        _row(
            "Obligations",
            f"{replica.queued} queued · {replica.in_flight} in flight",
        ),
        _row("Backlog", "pending scan" if replica.backlog_pending else "none"),
        _row("Last failure", _failure(replica.last_failure)),
    ]
