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
import textwrap
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from tourclient import KvService, client
from tourclient.core.services.node import NodeService
from tourclient.exception import RequestRejectedError, UnknownServiceError
from tourctl.core.error import KV_ERROR_PROFILE, handle_error, raise_user_error
from tourctl.core.peer import peer_service
from tourctl.core.render import render_json, render_table
from tourlib.adapter import MsgPackSerializer
from tourlib.exceptions import EnvelopeError
from tourlib.models.version import Version

TypeName = Literal["auto", "str", "int", "float", "bool", "json", "bytes"]

_BOOL_TRUE = {"1", "true", "yes", "on"}
_BOOL_FALSE = {"0", "false", "no", "off"}
_PRETTY_WIDTH = 96
_WIRE_SERIALIZER = MsgPackSerializer()
LABEL_WIDTH = 17
_ACTIVE_KV_SERVICE: ContextVar[KvService | None] = ContextVar(
    "tourctl_active_kv_service", default=None
)
_INTERACTIVE_MODE: ContextVar[bool] = ContextVar(
    "tourctl_interactive_mode", default=False
)


@contextmanager
def use_kv_service(service: KvService) -> Iterator[None]:
    service_token = _ACTIVE_KV_SERVICE.set(service)
    interactive_token = _INTERACTIVE_MODE.set(True)

    try:
        yield
    finally:
        _INTERACTIVE_MODE.reset(interactive_token)
        _ACTIVE_KV_SERVICE.reset(service_token)


@asynccontextmanager
async def _kv_service(
    tourconf: str | Path | None,
    context_name: str | None,
) -> AsyncIterator[KvService]:
    active_service = _ACTIVE_KV_SERVICE.get()
    if active_service is not None:
        yield active_service
        return

    async with client(
        "kv",
        endpoint="client",
        tourconf=tourconf,
        context_name=context_name,
    ) as service:
        if not isinstance(service, KvService):
            raise UnknownServiceError("Unknown service: kv")

        yield service


def _kv_error_message(exc: Exception, context_name: str | None) -> str:
    message = handle_error(exc, context_name, KV_ERROR_PROFILE)
    return f"{message}{_resume_hint(exc)}"


def _resume_hint(exc: Exception) -> str:
    """Surface the handle that makes a partial write resumable.

    A quorum failure means the version is written somewhere and stays there.
    Hiding the handle would leave the operator with a failure they cannot act
    on, and tempt them into a second write under a new timestamp.
    """
    if not isinstance(exc, RequestRejectedError):
        return ""
    token = exc.details.get("token")
    if not isinstance(token, str) or not token:
        return ""

    command = "/repair" if _INTERACTIVE_MODE.get() else "tourctl repair"
    return (
        "\nThe version is written but under-replicated. Resume it with:\n"
        f"  {command} {token}"
    )


def _parse_bool(value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in _BOOL_TRUE:
        return True
    if lowered in _BOOL_FALSE:
        return False
    raise ValueError(f"invalid bool value: {value!r}")


def _infer_type(value: str) -> Any:
    lowered = value.strip().lower()
    if lowered in {"true", "false"}:
        return _parse_bool(value)

    if _looks_like_int(value):
        return int(value, 10)
    if _looks_like_float(value):
        return float(value)

    if _looks_like_json(value):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value

    return value


def _looks_like_int(value: str) -> bool:
    stripped = value.strip()
    if not stripped:
        return False
    if stripped[0] in "+-":
        return stripped[1:].isdigit()
    return stripped.isdigit()


def _looks_like_float(value: str) -> bool:
    stripped = value.strip().lower()
    if not stripped:
        return False
    if _looks_like_int(stripped):
        return False
    if "." in stripped or "e" in stripped:
        try:
            float(stripped)
        except ValueError:
            return False
        return True
    return False


def _looks_like_json(value: str) -> bool:
    stripped = value.strip()
    return stripped.startswith(("{", "[", '"')) or stripped.lower() in {
        "true",
        "false",
        "null",
    }


def _parse_typed_value(value: str, type_name: TypeName) -> Any:
    if type_name == "auto":
        return _infer_type(value)
    if type_name == "str":
        return value
    if type_name == "int":
        return int(value, 10)
    if type_name == "float":
        return float(value)
    if type_name == "bool":
        return _parse_bool(value)
    if type_name == "json":
        return json.loads(value)
    return base64.b64decode(value, validate=True)


def _parse_file_content(payload: bytes, type_name: TypeName) -> Any:
    if type_name == "bytes":
        return payload
    if type_name == "auto":
        return payload
    text = payload.decode("utf-8")
    return _parse_typed_value(text, type_name)


def _parse_value(value: str, type_name: TypeName | None) -> Any:
    if value.startswith("@"):
        payload = Path(value[1:]).read_bytes()
        if type_name is None:
            return payload
        return _parse_file_content(payload, type_name)

    if type_name is None:
        return _parse_typed_value(value, "auto")
    return _parse_typed_value(value, type_name)


def _json_safe(value: Any) -> Any:
    if isinstance(value, bytes):
        return {
            "type": "bytes",
            "base64": base64.b64encode(value).decode("ascii"),
        }
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_json_safe(item) for item in value]
    return value


def _decode_if_wire_encoded(value: Any) -> Any:
    if not isinstance(value, bytes):
        return value
    try:
        return _WIRE_SERIALIZER.decode(value)
    except ValueError:
        return value


def _version_to_render_dict(version: Version) -> dict[str, Any]:
    payload = version.to_dict()
    address = payload["address"]
    return {
        "address": {
            "key": _decode_if_wire_encoded(address["key"]),
            "namespace": _decode_if_wire_encoded(address["namespace"]),
        },
        "data": _decode_if_wire_encoded(payload["data"]),
        "meta": payload["meta"],
    }


def _stringify_pretty_value(value: Any) -> str:
    if isinstance(value, bytes):
        b64 = base64.b64encode(value).decode("ascii")
        return f"{b64} ({len(value):,} bytes total)"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float, bool)) or value is None:
        return str(value)
    return render_json(_json_safe(value))


def _format_labeled_block(label: str, value: Any) -> str:
    payload = _stringify_pretty_value(value)
    lines = payload.splitlines() or [""]

    first = f"  {label:<{LABEL_WIDTH}}{lines[0]}"
    if len(lines) > 1:
        rest = [" " * (LABEL_WIDTH + 2) + line for line in lines[1:]]
        return "\n".join([first, *rest])

    if len(first) <= _PRETTY_WIDTH:
        return first

    wrapped = textwrap.wrap(
        lines[0],
        width=max(20, _PRETTY_WIDTH - LABEL_WIDTH - 2),
        break_long_words=False,
        break_on_hyphens=False,
    )
    out = [f"  {label:<{LABEL_WIDTH}}{wrapped[0]}"]
    out.extend(" " * (LABEL_WIDTH + 2) + part for part in wrapped[1:])
    return "\n".join(out)


def _format_hlc_wall_clock(wall_ms: Any) -> str | None:
    if isinstance(wall_ms, bool) or not isinstance(wall_ms, int):
        return None
    try:
        dt = datetime.fromtimestamp(wall_ms / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None

    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _version_metadata(
    meta: Any,
) -> tuple[str | None, str | None, int | None]:
    if not isinstance(meta, Mapping):
        return None, None, None

    ts = meta.get("ts")
    quorum_write = meta.get("quorum_write")
    if isinstance(quorum_write, bool) or not isinstance(quorum_write, int):
        quorum_write = None

    if not isinstance(ts, Mapping):
        return None, None, quorum_write

    wall_ms = ts.get("wall_ms")
    wall_clock = _format_hlc_wall_clock(wall_ms)
    counter = ts.get("counter")
    node_id = ts.get("node_id")
    if (
        wall_clock is None
        or isinstance(counter, bool)
        or not isinstance(counter, int)
        or not isinstance(node_id, str)
        or not node_id
    ):
        return None, None, quorum_write

    version = f"{wall_ms}:{counter}:{node_id}"

    return version, wall_clock, quorum_write


def _format_record(
    value: Any,
    *,
    title: str,
    quorum_label: str,
    quorum: int,
) -> str:
    if value is None:
        return "Not found."

    if not isinstance(value, Mapping):
        return _format_labeled_block("Value:", value)

    address = value.get("address")
    if not isinstance(address, Mapping):
        return _format_labeled_block("Value:", value)

    version, wall_clock, version_quorum = _version_metadata(value.get("meta"))
    fields: list[tuple[str, Any]] = [
        ("Namespace", address.get("namespace")),
        ("Key", address.get("key")),
    ]

    if title != "Deleted":
        fields.append(("Value", value.get("data")))
    if version is not None:
        fields.append(("Version", version))
    if wall_clock is not None:
        fields.append(("Time", wall_clock))
    fields.append((quorum_label, quorum))
    if title == "Found" and version_quorum is not None:
        fields.append(("Version quorum", version_quorum))

    lines = [title]
    lines.extend(_format_labeled_block(label, field) for label, field in fields)
    return "\n".join(lines)


async def _run_put(
    *,
    key: Any,
    value: Any,
    namespace: Any,
    quorum_write: int,
    tourconf: str | Path | None,
    context_name: str | None,
) -> dict[str, Any] | None:
    async with _kv_service(tourconf, context_name) as kv_service:
        version = await kv_service.put(
            namespace=namespace, key=key, value=value, quorum_write=quorum_write
        )
        return None if version is None else _version_to_render_dict(version)


async def _run_get(
    *,
    key: Any,
    namespace: Any,
    quorum_read: int,
    tourconf: str | Path | None,
    context_name: str | None,
) -> dict[str, Any] | None:
    async with _kv_service(tourconf, context_name) as kv_service:
        response = await kv_service.get(
            namespace=namespace, key=key, quorum_read=quorum_read
        )
        return None if response is None else _version_to_render_dict(response)


async def _run_delete(
    *,
    key: Any,
    namespace: Any,
    quorum_write: int,
    tourconf: str | Path | None,
    context_name: str | None,
) -> dict[str, Any] | None:
    async with _kv_service(tourconf, context_name) as kv_service:
        version = await kv_service.delete(
            namespace=namespace, key=key, quorum_write=quorum_write
        )
        return None if version is None else _version_to_render_dict(version)


async def _run_repair(
    *,
    token: str,
    quorum_write: int,
    tourconf: str | Path | None,
    context_name: str | None,
) -> dict[str, Any]:
    async with _kv_service(tourconf, context_name) as kv_service:
        result = await kv_service.repair(token=token, quorum_write=quorum_write)
        return dict(result)


async def kv_explain(
    *,
    address: str,
    key: str,
    namespace: str,
    key_type: TypeName = "str",
    namespace_type: TypeName = "auto",
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    try:
        typed_key = _parse_typed_value(key, key_type)
        typed_namespace = _parse_typed_value(namespace, namespace_type)
    except (ValueError, json.JSONDecodeError) as exc:
        raise_user_error(f"Invalid KV input: {exc}")

    try:
        async with peer_service("node", address, tourconf, context_name) as service:
            assert isinstance(service, NodeService)
            report = await service.explain(namespace=typed_namespace, key=typed_key)
    except (
        OSError,
        ValueError,
        OverflowError,
        KeyError,
        TimeoutError,
        UnknownServiceError,
        RequestRejectedError,
        EnvelopeError,
    ) as exc:
        raise_user_error(_kv_error_message(exc, context_name))

    document = report.to_dict()
    document["namespace"] = _json_safe(typed_namespace)
    document["key"] = _json_safe(typed_key)
    document["complete"] = len(report.preferences) == report.replication_factor
    if as_json:
        return render_json(document)

    rows = [
        (str(rank), item.node_id, item.address, item.phase, item.probe or "—")
        for rank, item in enumerate(report.preferences, 1)
    ]
    lines = [
        f"Key placement · observer: {report.observer}",
        "",
        f"  {'Namespace':<20}{_stringify_pretty_value(typed_namespace)}",
        f"  {'Key':<20}{_stringify_pretty_value(typed_key)}",
        f"  {'Partition':<20}{report.partition}",
        "",
    ]
    lines.extend(
        "    " + line
        for line in render_table(
            ("Preference", "Node", "Address", "Phase", "Probe"), rows
        )
    )
    status = "Complete" if len(rows) == report.replication_factor else "Incomplete"
    lines.extend(
        ["", f"{status} preference list: {len(rows)}/{report.replication_factor}"]
    )
    return "\n".join(lines)


async def kv_put(
    *,
    key: str,
    value: str,
    namespace: str,
    key_type: TypeName = "str",
    value_type: TypeName | None = None,
    namespace_type: TypeName = "auto",
    quorum_write: int = 1,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    try:
        typed_key = _parse_typed_value(key, key_type)
        typed_namespace = _parse_typed_value(namespace, namespace_type)
        typed_value = _parse_value(value, value_type)
    except (
        FileNotFoundError,
        UnicodeDecodeError,
        ValueError,
        json.JSONDecodeError,
    ) as exc:
        raise_user_error(f"Invalid KV input: {exc}")

    try:
        version = await _run_put(
            key=typed_key,
            value=typed_value,
            namespace=typed_namespace,
            quorum_write=quorum_write,
            tourconf=tourconf,
            context_name=context_name,
        )
    except Exception as exc:
        raise_user_error(_kv_error_message(exc, context_name))

    if as_json:
        return render_json(_json_safe(version))

    return _format_record(
        version,
        title="Written",
        quorum_label="Write quorum",
        quorum=quorum_write,
    )


async def kv_get(
    *,
    key: str,
    namespace: str,
    key_type: TypeName = "str",
    namespace_type: TypeName = "auto",
    quorum_read: int = 1,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    try:
        typed_key = _parse_typed_value(key, key_type)
        typed_namespace = _parse_typed_value(namespace, namespace_type)
    except (ValueError, json.JSONDecodeError) as exc:
        raise_user_error(f"Invalid KV input: {exc}")

    try:
        version = await _run_get(
            key=typed_key,
            namespace=typed_namespace,
            quorum_read=quorum_read,
            tourconf=tourconf,
            context_name=context_name,
        )
    except Exception as exc:
        raise_user_error(_kv_error_message(exc, context_name))

    if as_json:
        return render_json(_json_safe(version))

    return _format_record(
        version,
        title="Found",
        quorum_label="Read quorum",
        quorum=quorum_read,
    )


async def kv_delete(
    *,
    key: str,
    namespace: str,
    key_type: TypeName = "str",
    namespace_type: TypeName = "auto",
    quorum_write: int = 1,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    try:
        typed_key = _parse_typed_value(key, key_type)
        typed_namespace = _parse_typed_value(namespace, namespace_type)
    except (ValueError, json.JSONDecodeError) as exc:
        raise_user_error(f"Invalid KV input: {exc}")

    try:
        version = await _run_delete(
            key=typed_key,
            namespace=typed_namespace,
            quorum_write=quorum_write,
            tourconf=tourconf,
            context_name=context_name,
        )
    except Exception as exc:
        raise_user_error(_kv_error_message(exc, context_name))

    if as_json:
        return render_json(_json_safe(version))

    return _format_record(
        version,
        title="Deleted",
        quorum_label="Write quorum",
        quorum=quorum_write,
    )


async def kv_repair(
    *,
    token: str,
    quorum_write: int = 1,
    as_json: bool = False,
    tourconf: str | Path | None = None,
    context_name: str | None = None,
) -> str:
    if not token.strip():
        raise_user_error("Invalid KV input: repair token must not be empty")

    try:
        result = await _run_repair(
            token=token.strip(),
            quorum_write=quorum_write,
            tourconf=tourconf,
            context_name=context_name,
        )
    except Exception as exc:
        raise_user_error(_kv_error_message(exc, context_name))

    if as_json:
        return render_json(_json_safe(result))

    return _render_repair(result)


def _render_repair(result: Mapping[str, Any]) -> str:
    issue = result.get("issue")
    replicas = result.get("replicas")
    return "\n".join(
        [
            "Write repair",
            _format_labeled_block("Result", issue),
            _format_labeled_block("Replicas", replicas),
            _format_labeled_block("Token", result.get("token")),
        ]
    )
