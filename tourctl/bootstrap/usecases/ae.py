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

from cyclopts import App

from tourctl.bootstrap.terminal import _finish_progress_line, progress_writer
from tourctl.bootstrap.usecases.common import GlobalOptions
from tourctl.core.ae import (
    inspect_bucket,
    inspect_buckets,
    inspect_partition,
    inspect_partitions,
    inspect_version,
    inspect_versions,
    parse_hlc,
    parse_range,
    parse_version_range,
    run_ae,
)
from tourctl.core.render import render_json
from tourlib.models.ae import (
    BucketListRequest,
    BucketRequest,
    PartitionRequest,
    PartitionsRequest,
    RunRequest,
    VersionRequest,
    VersionsRequest,
)

ae_app = App(name="ae", help="Replica anti-entropy diagnostics and targeted runs.")


@ae_app.command(name="run")
async def run(
    address1: str,
    address2: str,
    pid: int,
    *,
    bucket: int | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Run anti-entropy between two explicitly selected replicas.

    :param address1: Peer address of the initiating node.
    :param address2: Peer address of the other replica.
    :param pid: Partition ID to reconcile.
    :param bucket: Limit reconciliation to this bucket.
    :param json: Print the final report as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()
    try:
        request = RunRequest(address2, pid, bucket)
    except ValueError as exc:
        detail = str(exc)
        raise SystemExit(
            render_json({"result": "failed", "error": detail}) if json else detail
        ) from None

    try:
        return await run_ae(
            address1,
            request,
            as_json=json,
            tourconf=opts.tourconf,
            context_name=opts.context,
        )
    finally:
        _finish_progress_line()


@ae_app.command(name="partitions")
async def partitions(
    address: str,
    *,
    all: bool = False,
    limit: int = 20,
    cursor: int | None = None,
    owned: str | None = None,
    range: str | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """List non-empty partitions from an observer's replica view.

    :param address: Peer address of the observer node.
    :param all: Include partitions with empty roots.
    :param limit: Maximum number of partitions returned.
    :param cursor: Resume after this partition ID.
    :param owned: Keep partitions for which this node is a replica.
    :param range: Inclusive partition range in FROM:TO format.
    :param json: Print complete roots as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        first, last = parse_range(range)
        request = PartitionsRequest(
            all=all,
            limit=limit,
            cursor=cursor,
            owned=owned,
            first=first,
            last=last,
        )
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    progress = None if json else progress_writer.get()

    try:
        return await inspect_partitions(
            address,
            request,
            as_json=json,
            tourconf=opts.tourconf,
            context_name=opts.context,
            progress=progress,
        )
    finally:
        # asyncio.run isolates this context from the one-shot result renderer.
        _finish_progress_line()


@ae_app.command(name="partition")
async def partition(
    address: str,
    pid: int,
    *,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Show every expected replica root for one partition.

    :param address: Peer address of the observer node.
    :param pid: Partition ID to inspect.
    :param json: Print complete roots as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        request = PartitionRequest(pid=pid)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    return await inspect_partition(
        address,
        request,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@ae_app.command(name="buckets")
async def buckets(
    address: str,
    pid: int,
    *,
    limit: int = 20,
    cursor: int | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """List observed buckets in a partition.

    :param address: Peer address of the observer node.
    :param pid: Partition ID to inspect.
    :param limit: Maximum number of buckets returned.
    :param cursor: Resume below this bucket ID.
    :param json: Print complete cells as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        request = BucketListRequest(pid=pid, limit=limit, cursor=cursor)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    return await inspect_buckets(
        address,
        request,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@ae_app.command(name="bucket")
async def bucket(
    address: str,
    pid: int,
    bucket_id: int,
    *,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Show one bucket's cell on every expected replica.

    :param address: Peer address of the observer node.
    :param pid: Partition ID to inspect.
    :param bucket_id: Bucket ID to inspect.
    :param json: Print complete cells as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        request = BucketRequest(pid=pid, bucket_id=bucket_id)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    return await inspect_bucket(
        address,
        request,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@ae_app.command(name="versions")
async def versions(
    address: str,
    pid: int,
    bucket_id: int,
    *,
    namespace: str | None = None,
    range: str | None = None,
    limit: int = 20,
    cursor: str | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """List observed versions in one bucket.

    :param address: Peer address of the observer node.
    :param pid: Partition ID to inspect.
    :param bucket_id: Bucket ID to inspect.
    :param namespace: Keep versions for this namespace.
    :param range: Inclusive HLC wall-time range in FROM:TO format.
    :param limit: Maximum number of versions returned.
    :param cursor: Resume after this version cursor.
    :param json: Print version observations as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        first, last = parse_version_range(range)
        request = VersionsRequest(
            pid=pid,
            bucket_id=bucket_id,
            namespace=namespace,
            first_wall_ms=first,
            last_wall_ms=last,
            limit=limit,
            cursor=cursor,
        )
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    return await inspect_versions(
        address,
        request,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )


@ae_app.command(name="version")
async def version(
    address: str,
    pid: int,
    hlc: str,
    *,
    limit: int = 20,
    cursor: str | None = None,
    json: bool = False,
    opts: GlobalOptions | None = None,
) -> str:
    """Find every observed address for one HLC.

    :param address: Peer address of the observer node.
    :param pid: Partition ID to inspect.
    :param hlc: Complete HLC in wall_ms:counter:node_id format.
    :param limit: Maximum number of matching versions returned.
    :param cursor: Resume after this version cursor.
    :param json: Print version observations as JSON.
    :param opts: Client configuration and context.
    """
    opts = opts or GlobalOptions()

    try:
        wall_ms, counter, node_id = parse_hlc(hlc)
        request = VersionRequest(
            pid=pid,
            wall_ms=wall_ms,
            counter=counter,
            node_id=node_id,
            limit=limit,
            cursor=cursor,
        )
    except ValueError as exc:
        raise SystemExit(str(exc)) from None

    return await inspect_version(
        address,
        request,
        as_json=json,
        tourconf=opts.tourconf,
        context_name=opts.context,
    )
