---
applyTo: "tourillon/core/**/*.py,tourillon/infra/**/*.py,tourillon/bootstrap/deps.py"
---

# Node runtime — core domain and adapters

## Layering (non-negotiable)

```
tourillon/core/      domain logic — depends ONLY on protocols
tourillon/infra/     concrete adapters (LMDB storage, OpenTelemetry)
tourillon/bootstrap/ composition root — the only place that picks implementations
```

- `tourillon/core/` must never import `lmdb`, `opentelemetry`, or anything from `tourillon/infra/`.
- New capability → extend the protocol in `tourillon/core/ports/`, implement in `tourillon/infra/`, wire in `tourillon/bootstrap/deps.py`.
- `deps.py` uses `functools.lru_cache(maxsize=1)` for process singletons (`get_app`, `peer_dispatcher`, `client_dispatcher`). Keep that pattern; do not introduce new global mutable state.

## Composition

`Application` holds adapters and the context; `Manager` constructs and owns the node services:
`Partitioner` + `HashSpace`, `TopologyManager`, `PeerPool`, `SimplePlacementStrategy`, `StorageService`, `NodeLifecycle`, `NodeStatusReporter`, `GossipService`, `AeReconciler`, `HLCClock`, `FailureDetectorProvider`.

Services receive their collaborators by constructor injection. Do not reach for globals or import `get_manager()` from inside `core/` — that helper exists for `bootstrap/handlers/` only.

## Storage access

```python
provider = await storage.transactional_for(group)
async with provider.transaction(write=True) as txn:
    txn.put(kv)
    txn.get(ref)
    results = await txn.results()
```

- Every operation is scoped to a **partition group**. Never bypass `transactional_for`.
- Schedule related operations in the same transaction; `await txn.results()` resolves them.
- Key and value encodings come from `tourillon/core/models/storageschema.py` (`Keyspace`, `KVPair`, `KVRef`). Never invent an ad-hoc byte layout.
- Write sessions must be short-lived; do not hold one across a network call.

## Ring, partitions and placement

- The hash space is `HashSpace(bits=128)`; the `Partitioner` splits it into `2**pshift` partitions grouped into `2**gshift` groups.
- A key maps to a partition; the partition maps to its successor vnode on the ring; the preference list is built by walking the ring from there, skipping members that are not eligible.
- `JOINING`, `READY`, `PAUSED` and `DRAINING` members are present on the topology ring. Normal placement excludes `JOINING`; AE uses joining and draining members to calculate synchronization sources and targets.
- Ring lookups must stay O(log n); the ring is a sorted token array. Any change here needs a property-style test over random token sets to prove placement stays deterministic and wrap-around is correct.
- Changing `pshift`, `gshift`, the hash function, the token layout or the preference-list walk is a **data-layout change**: it moves every key. Call that out explicitly.

## Replication, quorums and conflicts

- `StorageService` coordinates: it resolves the preference list, fans out `replication.read` / `replication.write` to peers, and applies locally.
- Request models use non-optional integer quorums (`quorum_read`, `quorum_write`) defaulting to 1, including write repair. Configurable defaults tied to replication factor are deferred.
- Conflict resolution is HLC-based last-writer-wins with deterministic tie-breaks. Any change to the comparison order must keep it a **total order** and be identical on every node, otherwise replicas diverge. Test with shuffled input.
- Deletes are tombstones, not removals. Preserve tombstone visibility semantics when touching read paths.
- Unwritable replicas receive durable handoff obligations delivered by anti-entropy. Preserve tombstone semantics during delivery.

## Gossip, membership and failure detection

- `GossipService`/`Gossiper` run a hot push loop plus an anti-entropy loop (`gossip.push`, `gossip.ping`/`gossip.pong`, `gossip.digest` → streamed `gossip.delta`).
- `TopologyManager` owns the member registry and rebuilds the ring on accepted updates; it notifies the AE view tracker so reconciliation can restart with the new topology.
- `PhiAccrual` computes local suspicion; `PeerFailureDetector` drives probes. Failure detection is **local and advisory** — never treat it as cluster-wide truth.
- Membership state changes must be idempotent and monotonic: re-applying an older update must not regress a member's phase.

## Replica synchronization

Join, drain and periodic reconciliation use anti-entropy. Preserve idempotent record application and the retry of durable obligations.
AE is the sole convergence point: read repair and handoff publish durable obligations, while periodic sweeps find and repair cold divergence.

Every AE `Scope` carries `retention_versions`; build it from `LocalStore.retention_versions`, never hard-code it. `LocalStore.apply()`, `put()` and `hint()` keep only the newest `retention_versions` versions per address and prune older ones in the same transaction with `Session.delete_record_many`, which also withdraws their digest contribution. A pushed record ignored by retention still counts as delivered (`PushResponse.delivery_count()`).

## Concurrency

- Long-running loops live in tasks owned by a service; they must be cancelled in `stop()` and awaited.
- Shutdown order matters: `NodeLifecycle.stop()` then peer pool, storage, telemetry. A failing step must not abort the remaining steps.
- Avoid unbounded task creation per inbound message or per peer; prefer bounded concurrency.
