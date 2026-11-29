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


def human_bytes(count: int) -> str:
    """Format a byte count as a human-readable string."""
    if count < 1024:
        return f"{count}B"

    for unit in ["KiB", "MiB", "GiB", "TiB"]:
        count /= 1024.0
        if count < 1024.0:
            return f"{count:.1f}{unit}"

    return f"{count:.1f}PiB"
