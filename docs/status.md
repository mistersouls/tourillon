# Current capabilities and limitations

Tourillon is a development preview, not a production-ready service. It has no
public stability guarantee. Do not use it for critical or irreplaceable data.

## What you can try today

- Run identical peer nodes without electing a leader or operating a central
  controller.
- Write, read, and delete key-value data through `tourctl`.
- Distribute and replicate data across nodes using hash-based placement.
- Request numeric read and write quorums for individual operations.
- Authenticate client and peer connections with mandatory mTLS.
- Report node status and use join synchronization and replica anti-entropy.
- Deliver hinted handoff and background read repair through the same
  anti-entropy convergence path used for join, drain, and periodic repair.
- Resume an under-replicated write explicitly through `kv.repair`.

These mechanisms are implemented; their presence is not a guarantee of
production reliability or a particular performance level.

## Important boundaries

| Area | Current limitation |
| --- | --- |
| Namespaces | Label data but do not provide tenant isolation, namespace ACLs, or quotas. |
| Authorization | mTLS authenticates connections; a trusted certificate is not a namespace-scoped permission. |
| Consistency | Quorums are per-request integers, not named strong/eventual consistency guarantees. |
| Conflicts | Concurrent updates are resolved automatically; application-level merge and preservation of every concurrent value are not provided. |
| Placement | Replicas are not placed according to rack, zone, or region anti-affinity. |
| Membership changes | Join and drain use AE synchronization; completion depends on reachable peers and settled views. |
| Repair | Read repair and handoff persist obligations that AE delivers; periodic sweeps reconcile cold divergence. Explicit `kv.repair` resumes a missing write quorum. |
| Version history | Every local write (client, replication, hint, anti-entropy) keeps the two newest versions of each key and deletes older ones in the same transaction; the retention is fixed and not configurable yet. |
| Scale | 10,000 nodes is a design objective, not a benchmarked or supported deployment size. |

The [Docker Compose example](../examples/docker/README.md) is a single-node
trial, not a production deployment or a demonstration of multi-node fault
tolerance. A successful local write/read is not evidence of behavior under
network partitions or node failures.

## Quorum output

`Quorum W` in the client output is the write quorum requested for that stored
version, **not the number of replicas that acknowledged it**. Request models
default an omitted write quorum to `1`; reads also default to a quorum of `1`.
An empty answer from a replica counts as a read response.

For a single-node example, request one acknowledgement explicitly:

```sh
tourctl put greeting "Hello, Tourillon!" --quorum-write 1 --tourconf ./tourconf.toml
```

## Next steps

Use the [installation guide](installation.md) or the Docker example to try the
current release. The [product vision](principles.md) describes future goals,
not additional capabilities available today.

For implementation details and contributor work items, see the
[architecture reference](architecture.md) and [backlog](backlog.md).
