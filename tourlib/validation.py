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

from collections.abc import Callable, Mapping
from dataclasses import fields
from typing import Any, TypeGuard

from tourlib.constant import MAX_NODE_ID_LEN_BYTES
from tourlib.exceptions import ValidationError


def payload_fields(data: object, *names: str) -> Mapping[str, Any]:
    if not isinstance(data, Mapping) or data.keys() != set(names):
        raise ValidationError(f"expected payload fields {names}")

    return data


def model_fields(data: object, model: type) -> dict[str, Any]:
    """Return a copy only if all declared fields, and no others, are present."""
    expected = {field.name for field in fields(model)}

    if not isinstance(data, Mapping) or data.keys() != expected:
        raise ValidationError(f"expected {model.__name__} fields {sorted(expected)}")

    return dict(data)


def is_integer(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_int(value: object, name: str, *, minimum: int | None = None) -> int:
    if not is_integer(value):
        raise ValidationError(f"{name} must be an integer")

    if minimum is not None and value < minimum:
        raise ValidationError(f"{name} must be >= {minimum}")

    return value


def validate_uint(
    value: object,
    name: str,
    minimum: int = 0,
    *,
    error: type[ValueError] = ValidationError,
) -> int:
    if not is_integer(value) or value < minimum:
        raise error(f"{name} must be an integer >= {minimum}")

    return value


def require_uint(document: Mapping[str, Any], name: str, minimum: int = 0) -> int:
    return validate_uint(document[name], name, minimum, error=ValueError)


def optional_uint(document: Mapping[str, Any], name: str) -> int | None:
    return None if document.get(name) is None else require_uint(document, name)


def validate_count(value: object, name: str) -> int:
    """Counters on node events and status reports must be built-in integers."""
    if type(value) is not int or value < 0:
        raise ValidationError(f"{name} must be a non-negative integer")

    return value


def validate_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValidationError(f"{name} must be a boolean")

    return value


def validate_text(
    value: object,
    name: str,
    *,
    nonblank: bool = False,
    error: type[ValueError] = ValidationError,
) -> str:
    if not isinstance(value, str) or not (value.strip() if nonblank else value):
        raise error(f"{name} must be a non-empty string")

    return value


def validate_bytes(value: object, name: str, size: int | None = None) -> bytes:
    if not isinstance(value, bytes):
        raise ValueError(f"{name} must be bytes")

    if size is not None and len(value) != size:
        raise ValueError(f"{name} must be {size} bytes")

    return value


def validate_array(
    value: object, name: str, *, error: type[ValueError] = ValidationError
) -> list[Any]:
    if not isinstance(value, list):
        raise error(f"{name} must be a list")

    return value


def require_array(document: Mapping[str, Any], name: str, limit: int) -> list[Any]:
    values = validate_array(document[name], name, error=ValueError)

    if len(values) > limit:
        raise ValueError(f"{name} holds more than {limit} entries")

    return values


def validate_node_id_size(node_id: str) -> None:
    node_id_size = len(node_id.encode("utf-8"))

    if node_id_size > MAX_NODE_ID_LEN_BYTES:
        raise ValueError(f"node_id must be <= {MAX_NODE_ID_LEN_BYTES} bytes (utf-8)")


def validate_node_id(value: str, field_name: str) -> str:
    node_id = validate_text(value, field_name)

    try:
        validate_node_id_size(node_id)
    except ValueError as exc:
        raise ValidationError(
            f"{field_name} must be <= {MAX_NODE_ID_LEN_BYTES} bytes (utf-8)"
        ) from exc

    return node_id


def validate_fields(
    model: object,
    *,
    counts: tuple[str, ...] = (),
    flags: tuple[str, ...] = (),
    texts: tuple[str, ...] = (),
    optional_texts: tuple[str, ...] = (),
) -> None:
    for name in counts:
        validate_count(getattr(model, name), name)

    for name in flags:
        if type(getattr(model, name)) is not bool:
            raise ValidationError(f"{name} must be a boolean")

    for name in texts:
        validate_text(getattr(model, name), name)

    for name in optional_texts:
        value = getattr(model, name)

        if value is not None and (not isinstance(value, str) or not value):
            raise ValidationError(f"{name} must be a non-empty string or null")


def require_named_table(
    document: Mapping[str, Any],
    key: str,
    factory: Callable[[Mapping[str, Any]], Any],
) -> dict[str, Any]:
    value = require_mapping(document, key)
    result: dict[str, Any] = {}
    for name, item in value.items():
        if not isinstance(name, str) or not name:
            raise ValidationError(f"{key} keys must be non-empty strings")
        if not isinstance(item, Mapping):
            raise ValidationError(f"{key}.{name} must be a table")
        result[name] = factory(item)
    return result


def require_mapping(document: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    value = document.get(key)
    if not isinstance(value, Mapping):
        raise ValidationError(f"{key} must be a table")
    return value


def require_str(document: Mapping[str, Any], key: str) -> str:
    return validate_text(document.get(key), key)
