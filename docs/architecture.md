# Tourillon architecture

Deep reference for contributors and AI agents. Complements [`AGENTS.md`](../AGENTS.md), which holds the working rules.

> Tourillon draws on general distributed-systems literature. It is not a reimplementation of any specific product, and no such product is named anywhere in this repository. Mechanisms are described here in neutral terms: ring, partition, group, preference list, quorum, handoff, anti-entropy.

---

## 1. Packages and dependency direction

```
            ┌───────────┐
            │  tourlib  │  envelope framing, transport, wire models,
            └─────┬─────┘  ports: Serializer / Persistence / MtlsCrypto
                  │
      ┌───────────┼─────────────┐
      │                         │
┌─────▼──────┐          ┌───────▼──────┐
│ tourillon  │          │  tourclient  │  async client + service registry
│ (node)     │          └───────┬──────┘
└────────────┘                  │
                          ┌─────▼─────┐
                          │  tourctl  │  operator CLI
                          └───────────┘
```

`tourlib` never imports `tourillon`, `tourclient` or `tourctl`. Inside `tourillon`:

```
bootstrap/   composition root: deps wiring, CLI, envelope handlers
   │ depends on
core/        domain logic — talks to protocols only
   ▲ implemented by
infra/       LMDB storage, OpenTelemetry telemetry
```

`core/` must never import `infra/` or a third-party backend. Implementation choice happens exclusively in `bootstrap/deps.py`.

---

## 2. Process startup

`tourillon node start` →

1. `get_app()` builds the singleton `Application` with the default adapters: `CryptographyMtlsAdapter`, `TomlPersistence`, `MsgPackSerializer`, `LMDBStorageProvider`, `OpenTelemetryProvider`, plus two `Dispatcher` instances (peer and client).
2. `Application.load_config()` reads the node TOML and initialises logging.
3. `Application.create_manager()` derives the server and client `ssl.SSLContext` from the embedded mTLS material and constructs the `Manager`.
4. `Manager` builds the node services (section 3).
5. `Manager.serve_forever()` installs `SIGINT`/`SIGTERM` handlers, starts the node, and waits.

Shutdown is ordered: `NodeLifecycle.stop()` (client server → join and drain tasks → gossip → peer server → AE), then peer pool, storage, telemetry. A failing manager shutdown step is logged and the remaining steps still run.

### Two servers, two dispatchers

| Server | Bind | Dispatcher | Traffic |
| --- | --- | --- | --- |
| Peer | `servers.peer.bind` | `peer_dispatcher()` | `gossip.*`, `replication.*`, `ae.*`, `aediag.*`, `kvdiag.*`, `node.*`, `probe.*` |
| Client | `servers.client.bind` | `client_dispatcher()` | `kv.*`, `probe.*` |

The peer server starts first; the client server only opens once the node has joined and reached `READY`, so clients are never routed to a node that cannot serve them.

**mTLS is mandatory.** `EnvelopeServer` refuses any SSL context whose `verify_mode` is not `CERT_REQUIRED`, for both peer and client listeners.

---

## 3. Manager composition

`Manager` owns and injects:

| Component | Responsibility |
| --- | --- |
| `Partitioner` + `HashSpace(bits=128)` | Hash keys, map to partitions and groups |
| `TopologyManager` | Member registry + the ring, rebuilt on accepted updates |
| `PeerPool` | Pooled mTLS `EnvelopeClient` connections to peers |
| `SimplePlacementStrategy` | Preference lists honouring the replication factor |
| `StorageService` | KV coordination: placement, replication, quorum, conflicts |
| `NodeLifecycle` | Startup, join, drain, anti-entropy, servers, shutdown |
| `GossipService` / `Gossiper` | Membership dissemination and anti-entropy |
| `AeReconciler` / `AeService` | Replica convergence and peer-facing anti-entropy operations |
| `NodeStatusReporter` | Single-node report for `node.status`: identity from the persisted node state, replicated partitions from the local replica view, gossip and replica anti-entropy counters |
| `HLCClock` | Hybrid logical clock, restored from storage at boot |
| `FailureDetectorProvider` | Per-peer phi-accrual detectors |

---

## 4. Key space, partitions and groups

- The hash space is 128-bit.
- The partitioner derives, from a key hash: a **partition id**, the **partition range**, and the **group** that owns it on disk.
- `pshift` controls the number of partitions (`2**pshift`), `gshift` the number of storage groups (`2**gshift`). The running defaults are `pshift=17`, `gshift=2`.
- Partitions are the unit of **placement and anti-entropy synchronization**; groups are the unit of **storage isolation** (one LMDB environment and one session provider per group).

A node contributes **vnodes** (tokens) to the ring according to its size class:

| Size | XS | S | M | L | XL | XXL |
| --- | --- | --- | --- | --- | --- | --- |
| Tokens | 1 | 2 | 4 | 8 | 16 | 32 |

> Changing `pshift`, `gshift`, the hash function or the token derivation relocates every key. Treat it as a data-layout change, never a routine tweak.

---

## 5. Placement and preference lists

1. Hash the `Address` (namespace + key, length-prefixed) into the hash space.
2. Map the hash to its partition.
3. Find the ring **successor vnode** of the partition's end token — that vnode's member is the natural placement.
4. Walk the ring forward collecting **distinct members** until the replication factor is satisfied.

Eligibility and roles:

- The topology ring includes `JOINING`, `READY`, `PAUSED` and `DRAINING` members. Normal placement excludes `JOINING`, while AE tracks joining and draining members to determine sources and targets.
- Each preference entry is annotated as readable, writable, or needing **handoff**, based on the member phase plus the local failure detector.
- Failure detection is **local and advisory**. Two nodes may legitimately disagree about a peer's liveness; the protocol must tolerate it.
- `kvdiag.explain` reports placement from the receiving peer endpoint's local
  topology snapshot without accessing stored values. It reports an incomplete
  list against the replication factor and rejects an empty ring.

---

## 6. Read and write paths

### Write (`kv.put`, `kv.delete`)

1. The receiving node coordinates — there is no leader to forward to.
2. A `Version` record is stamped with an HLC timestamp from the local `HLCClock`.
3. The preference list is resolved for the key.
4. `replication.write` is fanned out to the targets in parallel; the local replica is applied directly.
5. Targets that are not writable receive a durable handoff obligation on the
   selected handoff node, with the intended owner as its target.
6. The coordinator verifies `quorum_write` acknowledgements before accepting; request models default omitted values to 1, including deletes and write repair.

The write quorum counts acknowledgements from handoff nodes as well as owners.
Consequently it is not a count of copies on the preference-list owners.
Quorums above the configured replication factor are rejected before any
replica is contacted or a version is created. A temporarily smaller
preference list does not invalidate a quorum within that limit: an attempted
write may still be partial and return a repair handle.

Deletes are **tombstones**, never physical removals, so a delete can win over a concurrent write by timestamp.

### Read (`kv.get`)

1. The preference list is resolved and `replication.read` is collected from the readable targets plus the local replica.
2. Visible versions are filtered (tombstones and hints have special handling).
3. Among owned records, the winner is selected by HLC timestamp, then by the
   serialized `TAGS` key (`partition id | timestamp | address`) as a tie-break.
   HLC timestamps compare by their encoded fields: wall time, counter, UTF-8
   node ID byte length, then node ID bytes. This is also the storage key order.
   Replica count and record contents do not enter this ordering.
4. The `quorum_read` response count is verified; request models default omitted values to 1. An empty replica response counts toward this quorum.
5. A tombstone winner is returned to the caller as "absent".
6. After a successful quorum, read repair retains the selected record
   on the coordinator and persists obligations for responding stale remote
   owners in one background transaction. Once committed, they are submitted
   to AE for delivery. The coordinator is updated locally without an
   obligation to itself. Repair never blocks the answer.

When a preference has a handoff, reads target the handoff instead of the owner,
even if the owner is draining and readable. An empty handoff response counts
toward the read quorum, while a hint is not selected as an owned record.
These quorum counts therefore do not imply that a read intersects an owner
write quorum.

The `placement.read_repair` configuration has no effect on read repair.

For a given address, records with the same HLC timestamp share the same
storage key. The store keeps the first successful insertion rather than
comparing different contents under that key; this assumes that a key
identifies one record consistently across replicas.

### Resuming an under-replicated write (`kv.repair`)

A write that misses its requested `quorum_write` is **not rolled back**: the version exists wherever it landed. Rather than hide that, the failure carries an opaque **handle** designating the exact version.

1. The client hands the handle back through `kv.repair`.
2. The receiving node decodes it, recomputes the partition id from the address and refuses a mismatch or an implausibly distant timestamp — all local, before any RPC.
3. `replication.lookup` asks each replica whether it holds that exact version; a copy surviving only as a hint can serve as the source but never counts as its owner's durability.
4. Missing owners receive the version; an unavailable owner's handoff receives
   an obligation instead. Owners are looked up again before counting durability,
   because an acknowledged write may have been discarded by retention. Handoff
   copies never count toward this owner quorum. A repair may therefore report a
   quorum failure with the same handle and be retried.

The handle makes a partial write resumable instead of pushing the operator towards a second write under a new timestamp.

`StorageService` in `tourillon/core/services/storage.py` looks up a version
on the selected handoff node and uses the final owner as the obligation target.

### Hinted handoff delivery

Writes first create a durable obligation when an intended replica is not
writable. The obligation is then an AE delivery unit: it carries the target
owner and is retried until the owner acknowledges the record or the
obligation is obsolete.

---

## 7. Membership and failure detection

Gossip kinds:

| Kind | Purpose |
| --- | --- |
| `gossip.push` → `gossip.push.accept` | Hot-path dissemination of fresh member state |
| `gossip.ping` → `gossip.pong` | Liveness and round-trip sampling |
| `gossip.digest` → streamed `gossip.delta` | Anti-entropy reconciliation of divergent views |

`Gossiper` runs two loops: a **hot loop** for recent changes and an **anti-entropy loop** for membership convergence. `TopologyManager` applies accepted updates to the registry, rebuilds the ring, and notifies the replica-view tracker when topology changes.
Accepted hot-path updates are relayed through the configured bounded fan-out
while their hop budget remains; stale updates are not forwarded.

`PhiAccrual` turns inter-arrival times of successful probes into a suspicion value; `PeerFailureDetector` drives probes per peer and exposes a status consumed by placement.

The peer pool reserves capacity before connecting a new peer, so an initial
connection attempt does not hold the pool-wide lock. Concurrent acquisitions
of that peer share the resulting connection; shutdown waits for in-flight
connections. Address refresh also connects outside the lock and keeps the
previous client alive until its leases end. Some connection cleanup paths still
perform I/O under the pool-wide lock.
`lease_address(address, identify=callback)` reserves capacity before opening
a discovery connection. The required callback returns `(node_id, address)`;
the pool then reuses an existing peer or adopts the connection, with topology
addresses taking precedence. Identification never publishes a topology member.
Failures and cancellation close discovery and release its reservation.

Invariants:

- Member updates are **monotonic** — a stale update must never regress a member's phase.
- Applying the same update twice is a no-op.
- A node's own record is authoritative for its own phase.

---

## 8. Replica convergence

Replica anti-entropy is the background convergence point:

- read repair creates obligations for stale replicas;
- unwritable write targets create hinted-handoff obligations;
- periodic sweeps reconcile divergence that has no explicit write or read
  trigger;
- join synchronization fills joining replicas and drain synchronization hands
  owned ranges off to the surviving placement.

`AeReconciler` tracks replica views and runs bounded sessions and periodic
sweeps. It compares partition roots and buckets, then exchanges divergent
records through `ae.roots`, `ae.buckets`, `ae.range`, `ae.keys`, `ae.fetch`
and `ae.push`. View changes interrupt stale work. Join waits for `sync_in`
before becoming `READY`; drain waits for `sync_out` before publishing `IDLE`.
Push rejects an entire batch if a record is not an owned version or its
address hashes outside the scoped partition. Pull likewise refuses foreign
records rather than applying them.

The peer-only `ae` service exposes read-only operator diagnostics through
`aediag.partitions` and `aediag.buckets` for lists, and `aediag.partition`
and `aediag.bucket` for individual details.
The observer uses its local replica view and the existing `ae.roots` exchange
to report partition roots; it does not alter reconciliation or repair state.
`tourctl ae run ADDRESS1 ADDRESS2 PID [--bucket BUCKET]` asks the first node
to run one bidirectional, bounded replica session. It identifies the second
through `node.info` inside `PeerPool.lease_address` and holds that lease for
the exchange. Both identities must be distinct replicas of the partition;
ordinary view and retention checks still apply. Manual sessions use fresh
checkpoints, configured repair/scan budgets and a 120-second deadline, without
sweep backoff or automatic retry. Final digest verification includes versions
newer than the transfer cutoff. Reports distinguish completion, partial work
and failure, preserving acknowledged application and record-byte counts.
`tourctl ae partitions` follows returned cursors until its result limit, the
end of the range or its 60-second client-side scan budget.
`tourctl ae partition` requests one partition directly and returns a detail
response rather than a one-entry page.
`tourctl node join <peer-address>` and `tourctl node drain <peer-address>` use
peer RPC. Without `--wait`, acceptance confirms only that the operation was
started. With `--wait`, a single RPC streams acceptance, observed milestones
and an explicit completion or failure. Silent heartbeat frames keep the stream
alive between observations; during join/drain anti-entropy, transfer frames
report operation-scoped received/sent bytes, time since synchronization began and prolonged periods
without new transferred data. The terminal refreshes one status line every
heartbeat interval; redirected output keeps each update as a flushed line.
Transfer totals are observed bytes, not a completion percentage or an estimate
of remaining work. Disconnecting or pressing Ctrl+C stops observation,
not the operation: the client reports an unknown result and never resubmits it.
Use `node status <peer-address>` to check
the node's present state; it is not a record of the operation's outcome. A node rejects a drain
unless it is `READY`, no join or drain is in progress, and another node is on
the ring. Failed handoff leaves the node `DRAINING`.

`MembershipOperation` owns the observation queue, independently of the peer
connection. Lifecycle code receives that operation directly, including when
resuming a persisted join or drain at startup. It hands the reconciler a single
`Goal` (kind `sync_in` for join, `sync_out` for drain) through `sync(goal)`; the
goal's kind selects the direction. The goal is shared by that operation's AE
sessions and retries, never the background sweep counters: sessions record only
received bytes for `sync_in` and delivered bytes for `sync_out`. AE updates this
object without calling back into the lifecycle or knowing about terminal output.

The node protocol carries typed events, not display labels. Request payloads
require explicit `wait` and, for join, `seeds` fields. Acceptance and completion
carry `node_id`; progress carries a `NodeStage` and, on sync completion, the
operation's total transferred bytes; transfer carries `direction`,
`bytes_transferred`, `elapsed_seconds` and `idle_seconds`. Rejection and failure
carry a message. Old payload shapes are rejected rather than decoded leniently.
`NodeService.join(JoinRequest(...))` and `NodeService.drain(DrainRequest(...))`
each return an async event stream, ending at acceptance when `wait=False`.
Admission rejection raises `RequestRejectedError`; post-admission failure is
an explicit event. The client checks response ordering, node identity and
operation-specific stages/directions. CLI rendering consumes that stream and
marks live updates explicitly; terminal code does not infer them from their text.

The reconciler reloads and delivers persisted obligations through a bounded
`ObligationQueue`. Read repair and new handoff writes submit obligations after
the source version and obligations are committed in one transaction.
Queue overflow does not discard durable work: backlog obligations remain in
storage and are reloaded for later delivery. Read repair is best-effort until
its background transaction commits.

### Version retention

Each AE request `Scope` carries `pids`, the replica-view hash and the sender's
`retention_versions`. `AeService` rejects a scope whose retention differs from
its own with `INVALID`, so two replicas never reconcile under different
policies.

Every local write applies retention, not only AE: `LocalStore.apply()` (AE),
`LocalStore.put()` (coordinator and `replication.write`) and `LocalStore.hint()`
keep at most `retention_versions` versions per address (default
`RETENTION_VERSIONS = 2` in `tourillon/core/storage/local.py`). For every
address in a batch it ranks the stored and incoming versions by HLC timestamp
and keeps the newest ones:

| Disposition | Meaning |
| --- | --- |
| `applied` | Incoming version inserted. |
| `already_present` | Same version already stored. |
| `ignored_retention` | Incoming version older than the retained set; not written. |

Stored versions falling outside the retained set are deleted in the same
transaction through `Session.delete_record_many`, which also removes their
contribution to the partition and bucket digests. `ae.push` answers with the
three counters; `PushResponse.delivery_count()` counts ignored versions as
delivered so obligations and sync sessions do not retry them.

`put` returns `True` only for `applied`. `hint` writes its delivery obligations
even when the record is ignored; delivery resolves an obligation to the newest
local version whose timestamp covers it. Pruning runs in the same write
transaction, so it adds no commit.

For batch application, stored-version scans are submitted in groups of at most
128 addresses per transaction round trip. Histories that exceed a scan page
are paginated before ranking; insertion, pruning and digest updates still share
the same group write transaction. Batching reduces scheduling overhead but does
not bound the total duration of a large write transaction.

Nodes synchronize replicas through AE.

---

## 9. Wire protocol

```
Envelope := header(32 bytes) || kind(UTF-8) || payload
header   := >B H B 16s I B 7s
            proto_version | schema_id | mode | correlation_id | payload_len | kind_len | reserved
mode     := 0 RPC | 1 fire-and-forget
```

- `kind` is lowercase `domain.action`, regex-validated; responses are `<kind>.accept` / `<kind>.reject`; transport-level problems use `transport.error`.
- Payloads are serialized by the injected `Serializer`; MsgPack is the default and declares its own `schema_id`. Extension and timestamp values are rejected during decoding, including when nested.
- `replay_envelope()` builds a response that preserves `proto_version`, `schema_id`, `mode` and `correlation_id`.
- `EnvelopeClient` multiplexes concurrent requests over one connection, routing replies by `correlation_id` to pending futures (RPC) or queues (streams).
- Limits come from `tourlib/constant.py`: 16 MiB user payload, 18 MiB envelope ceiling, 30 s response timeout, 5 s connection timeout, 255-byte kind, 63-byte node id and namespace, 128-byte key.
- RPC response deadlines include the send and response wait; stream sends and
  fire-and-forget sends are bounded as well. A timed-out write may still have
  reached the peer, so callers must not assume it was rolled back.

Handlers are async generators registered once per kind on the peer or client dispatcher; registering a duplicate kind raises.

---

## 10. Client and CLI

`tourclient` exposes a **service registry** mapping a service name to a factory and the endpoints it is valid on:

| Service | Endpoints | Kinds |
| --- | --- | --- |
| `probe` | client, peer | `probe.ping` → `probe.pong` |
| `kv` | client, peer | `kv.put` / `kv.get` / `kv.delete` / `kv.repair` |
| `node` | peer | `node.info` (identity and phase of the connected node); `node.list` (one membership page); `node.join`, `node.drain` (RPC event streams ending at admission or completion); `kvdiag.explain` (local placement inspection) |
| `membership` | peer | `membership.vnodes` (sorted ring tokens and primary PID ranges); `membership.view` (bounded member page); `membership.sync` (bounded two-way gossip exchange with an explicit target address) |
| `status` | peer | `node.status` → `node.status.accept` (one report for the target node) |
| `ae` | peer | `aediag.partitions`, `aediag.partition`, `aediag.buckets`, `aediag.bucket` |

`gossip.*`, `replication.*` and AE synchronization operations are internal to
the cluster and deliberately have no client service.

`tourctl` builds on those services with cyclopts commands (`probe ping`, `node info`, `node status`, `node join`, `node drain`, `put`, `get`, `delete`, `repair`, `explain`). Running it without a command in a terminal opens an interactive console. `/put`, `/get`, `/delete` and `/repair` reuse a client session, report the responding node id, and reconnect without replaying a failed request. `/node info`, `/node join`, `/node drain`, `/node status` and `/explain` require an explicit peer address. They open a separate peer connection on demand, reuse it for that address, and close it before switching targets. They do not require a healthy KV connection. In-session prompt history supports arrow navigation and Ctrl+R search, while Tab completes slash commands and `/help` topics. Script commands keep their one-command session. Commands stay thin; rendering and error mapping live in `tourctl/core/`, which translates configuration, TLS/connectivity and protocol failures into actionable `SystemExit` messages instead of tracebacks.
If several completions match, Tab inserts only their common prefix and shows the choices. Type another letter to narrow the list, or select with the arrow keys and accept with Tab. A completed command gets a trailing space if it takes an argument; `/exit`, `/quit` and completed `/help` topics do not.
`/node list ADDRESS` requires the observer's peer address on every page. It pages that observer's membership registry by node ID without contacting members or walking the ring.
`/membership diff ADDRESS1 ADDRESS2` reads one local registry window per peer.
Each reports its first omitted ID; only IDs below both boundaries can be
compared. The resume cursor identifies the next member and field for the
same two observers. The token comparison uses a digest of sorted 128-bit
tokens, not the membership fingerprint (which covers only IDs and epochs).
Neither local probes nor replica data enter the comparison.
`/membership sync ADDRESS1 ADDRESS2` sends the request to the first node, which
uses `PeerPool.lease_address` and a `node.info` identification callback to contact
the second within pool limits, then runs the same ping/digest/
delta/push cycle as periodic anti-entropy, targeted at that address rather than
a randomly selected known member. The periodic peer selection is unchanged.
The final ping verifies the membership fingerprint (node IDs and epochs), not
every propagated field; `/membership diff` compares the complete exposed view.
Counts cover only updates accepted locally or acknowledged by the peer.

Interactive and one-shot commands put one blank line before and after a text result displayed in a terminal. Successful KV headings are green and bold, field labels are bold, and errors are red; keys and values remain plain. The interactive prompt also highlights the context and node ID in cyan and uncertain writes in yellow. Set `NO_COLOR` to disable colors and bold without changing terminal spacing. JSON (including `probe ping`) and output redirected to a file or pipe have no added styles or blank lines.
With automatic type inference, `1` and `0` are integers, `true` and `false`
are booleans, and `yes` and `on` remain strings. Explicit boolean type accepts
the additional boolean aliases; use explicit string type when an address
component must remain a string.

`tourillon config ca | client | node` generates the mTLS material and the TOML configuration files that both sides consume.
The generated client defaults to `127.0.0.1:7000` for the client endpoint and
`127.0.0.1:7001` for the peer endpoint, matching the generated node defaults.
On POSIX systems the generated CA private key is created owner-only, including
when overwriting an existing key. On Windows, filesystem ACLs are inherited
from the destination directory; operators must restrict that directory to
trusted accounts.

---

## 11. Storage model

The transactional `Storage` supplies one transaction provider per group.
`LocalStore` wraps those transactions to persist owned versions and their AE
digests; `LocalStore.timestamp()` restores the hybrid logical clock at boot.
Each version is stored under the same key in the `LOGS` (value) and `TAGS`
(tag) keyspaces. `Session.delete_record_many` deletes both halves; an
incomplete record (one half missing) is logged, its remaining half is deleted
and its digest is left unchanged. Version retention is described in
section 8.
Keyspaces and record layouts live in `tourillon/core/models/storageschema.py`.

Each storage group has its own directory named by group ID directly under
the configured `storage.data_dir`.

Configuration and node state are persisted through the `Persistence` port, TOML by default, with per-path locking and atomic replace.

---

## 12. Observability

Telemetry goes through the `Telemetry` / `TelemetryProvider` ports, implemented by the OpenTelemetry adapter in `tourillon/infra/adapter/telemetry/`. The port exposes `inject_context()` and `extract_context()`; the OpenTelemetry adapter encodes a sampled span as 26 bytes: version `0x01`, 16-byte trace ID, 8-byte parent span ID, and one byte of trace flags, in network byte order. It returns empty bytes if tracing is disabled or the span is invalid or unsampled. `extract_context()` scopes the remote parent and restores the previous context on exit; missing or invalid context starts a new trace when tracing is enabled. The encoding does not include `tracestate`. The peer pool, transport and gossip paths are instrumented. Logging uses `tourillon.core.log.logger` with lazy `%s` formatting and node/correlation context on request paths.

---

## 13. Where the design is deliberately open

The following are design decisions that have **not** been settled yet; see [`backlog.md`](backlog.md) for the actionable list.

- Namespaces exist on the wire and in addressing but have no registry, quota, or access-control semantics.
- Consistency is expressed as raw per-request quorum integers; there is no named consistency-level API.
- Integrating other external triggers with AE remains open.
- Placement has no failure-domain (anti-affinity) awareness.
- Drain and periodic reconciliation depend on reachable peers and settled replica views; their operational guarantees still need further validation.
