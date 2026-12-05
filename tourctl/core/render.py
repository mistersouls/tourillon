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

import json
from typing import Any


class JsonDocument(str):
    """Machine-readable output; terminal renderers must pass it through unchanged."""


def render_json(value: Any) -> JsonDocument:
    return JsonDocument(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))
