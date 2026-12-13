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

from collections.abc import AsyncIterator

from tourillon.bootstrap.deps import get_manager, peer_dispatcher
from tourillon.core.exceptions import AntiEntropyRejectError
from tourlib.envelope import Envelope, replay_envelope
from tourlib.handle import DictReplier, MalformedError
from tourlib.models.ae import (
    BucketListRequest,
    BucketRequest,
    PartitionRequest,
    PartitionsRequest,
    RunRequest,
    VersionRequest,
    VersionsRequest,
)
from tourlib.models.explain import ExplainRequest

dispatcher = peer_dispatcher()


@dispatcher.on("kvdiag.explain")
async def explain(request: Envelope) -> AsyncIterator[Envelope]:
    if request.mode != Envelope.MODE_RPC:
        return

    manager = get_manager()
    replier = DictReplier(manager.serializer, request)
    try:
        query = replier.decode(ExplainRequest)
        report = await manager.explain(query)
    except (MalformedError, ValueError) as exc:
        yield replay_envelope(
            kind="kvdiag.explain.reject",
            request=request,
            payload=manager.serializer.encode({"message": str(exc)}),
        )
        return

    yield replier.reply("kvdiag.explain.accept", report)


@dispatcher.on("aediag.run")
async def run(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        report = await manager.run_ae(replier.decode(RunRequest))
        yield replier.reply("aediag.run.accept", report)
    except (MalformedError, ValueError) as exc:
        yield replier.reply(
            "aediag.run.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.run.reject", exc)


@dispatcher.on("aediag.partitions")
async def partitions(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        page = await manager.diagnostics.partitions(replier.decode(PartitionsRequest))
        yield replier.reply("aediag.partitions.accept", page)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.partitions.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.partitions.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.partitions.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )


@dispatcher.on("aediag.partition")
async def partition(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        detail = await manager.diagnostics.partition(replier.decode(PartitionRequest))
        yield replier.reply("aediag.partition.accept", detail)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.partition.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.partition.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.partition.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )


@dispatcher.on("aediag.buckets")
async def inspect_buckets(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        page = await manager.diagnostics.buckets(replier.decode(BucketListRequest))
        yield replier.reply("aediag.buckets.accept", page)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.buckets.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.buckets.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.buckets.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )


@dispatcher.on("aediag.bucket")
async def inspect_bucket(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        detail = await manager.diagnostics.bucket(replier.decode(BucketRequest))
        yield replier.reply("aediag.bucket.accept", detail)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.bucket.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.bucket.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.bucket.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )


@dispatcher.on("aediag.versions")
async def inspect_versions(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        page = await manager.diagnostics.versions(replier.decode(VersionsRequest))
        yield replier.reply("aediag.versions.accept", page)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.versions.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.versions.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.versions.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )


@dispatcher.on("aediag.version")
async def inspect_version(request: Envelope) -> AsyncIterator[Envelope]:
    manager = get_manager()
    replier = DictReplier(manager.serializer, request)

    try:
        page = await manager.diagnostics.version(replier.decode(VersionRequest))
        yield replier.reply("aediag.version.accept", page)
    except MalformedError as exc:
        yield replier.reply(
            "aediag.version.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
    except AntiEntropyRejectError as exc:
        yield replier.reply("aediag.version.reject", exc)
    except ValueError as exc:
        yield replier.reply(
            "aediag.version.reject",
            AntiEntropyRejectError(AntiEntropyRejectError.INVALID, str(exc)),
        )
