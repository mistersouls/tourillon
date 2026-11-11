# Backlog — known gaps and defects

Working list for contributors and AI agents. Every entry was verified against the code at the time of writing and cites `file:line`.
Use [`.github/prompts/fix-bug.prompt.md`](../.github/prompts/fix-bug.prompt.md) for defects and [`.github/prompts/raise-coverage.prompt.md`](../.github/prompts/raise-coverage.prompt.md) for coverage work.

**Rules for this file**

- Keep entries factual and cited. If a claim cannot be traced to code, it does not belong here.
- When you fix an item, delete it in the same PR.
- When you leave a `# todo(<handle>):` marker in code, add a matching entry here.

---

## A. Unimplemented capabilities listed as product objectives

| # | Item | Evidence | Notes |
| --- | --- | --- | --- |
| A1 | **Namespaces are addressing-only.** `namespace` is carried in `Address`, requests and keyspaces, but there is no namespace registry, no isolation policy, no per-namespace replication settings. | `tourlib/models/version.py` (`Address`), `tourlib/models/kv.py` | `principles.md` lists namespace isolation and per-namespace management as objectives, not implemented guarantees. |
| A2 | **No ACLs.** Authorization is limited to mTLS peer authentication; any trusted certificate may read or write any namespace. | `tourillon/core/models/config.py` (TLS contexts), `tourillon/bootstrap/handlers/kv.py` | `principles.md` includes access-control lists among namespace-management objectives, not as an implemented feature. |
| A3 | **No quotas.** Nothing bounds per-namespace key count or stored bytes. | no implementation found | `principles.md` lists quota management as an objective, not an implemented feature. |
| A4 | **No named consistency levels.** Consistency is expressed as raw per-request `quorum_read` / `quorum_write` integers; request models default both to 1. | `tourlib/models/kv.py`, `tourillon/bootstrap/handlers/kv.py` | `principles.md` lists configurable consistency levels as an objective. |
| A5 | **No failure-domain aware placement.** Placement walks the ring and takes distinct members; there is no label model (rack / zone / region / provider) and no anti-affinity constraint. | `tourillon/core/partition/placement.py`, `tourillon/core/models/member.py` | `principles.md` lists label-based anti-affinity as an objective. Requires member labels on the gossip wire first. |
| A6 | **External trigger coverage is incomplete.** AE is the convergence point, and read repair plus handoff currently submit obligations; no general external-obligation API integrates every future trigger. | `tourillon/core/ae/reconciler.py` (`_obligations`), `tourillon/core/services/storage.py` | Keep new repair producers on the durable obligation contract unless periodic AE already covers the divergence. |
| A7 | **Read repair persistence is not exported to telemetry.** Background persistence failures are logged while delivery is counted separately by AE. | `tourillon/core/services/storage.py` (`_schedule_read_repair`), `tourillon/core/ae/reconciler.py` (`_obligation_event`) | Add telemetry for persistence success and failure. |

---

## B. Unimplemented code paths

| # | Item | Evidence |
| --- | --- | --- |
| B2 | **Local write does not re-check placement.** A replica applying `replication.write` does not validate the partition id against the address or confirm it is still a valid replication target for that key. | `tourillon/core/services/storage.py` (`StorageService.write`), `tourillon/core/gossip/registry.py:50-56` |
| B3 | **Ring rebuild is O(n) per accepted membership update**, with an O(n²) bootstrap merge, flagged in code as a scalability concern at the 10k-node target. | `tourillon/core/gossip/topology.py:170` |
| B4 | **Every placement lookup copies the whole membership table.** `TopologyManager.snapshot()` calls `registry.snapshot()`, which returns `dict(self._members)` under the manager lock, so each `preference_list` — one per client read and per client write — is O(number of known members). This is the cost that keeps B2 partial. | `tourillon/core/gossip/topology.py:75-81`, `tourillon/core/gossip/registry.py:50-56` |

---

## C. Defects

| # | Item | Evidence |
| --- | --- | --- |
| C1 | **Peer connection cleanup can serialize unrelated pool operations.** Initial connections and address refresh connect outside the pool lock, but some close paths still perform I/O while holding it. A failed initial connection also leaves no detector in the pool, and placement treats a missing detector as alive. | `tourillon/core/peer/pool.py` (`_finish_refresh`, `release`, `failure_detector`), `tourillon/core/partition/placement.py` (`preference_list`) |
| C2 | **Active probing does not expose a dead peer.** While probing is active, `status` unconditionally reports `SUSPECT`; a successful probe stops probing and resets observations. Detector lifetime is coupled to pooled connections, so detection and reconnection need to be designed together. | `tourillon/core/probe/detector.py` (`status`, `_probe_peer`), `tourillon/core/peer/pool.py` (`failure_detector`) |
| C3 | **Peer credentials are not bound to node identity or role.** Both server endpoints accept certificates issued by the configured authority; peer handlers do not bind the authenticated certificate to a member ID or distinguish operator and node roles. | `tourillon/core/models/config.py` (`TlsConfig._build_server_context`), `tourillon/core/transports/session.py`, `tourillon/bootstrap/handlers/replication.py` |
| C4 | **Membership epochs can be reused after state loss.** New local state starts at epoch zero, while the membership fingerprint hashes only node IDs and epochs. Different member contents at the same epoch can therefore produce the same fingerprint. | `tourillon/core/services/lifecycle.py` (`_load_or_create_state`, `_transition_to`), `tourillon/core/gossip/topology.py` (`_compute_fingerprint`) |

---

## D. Tooling, tests and process

| # | Item | Evidence |
| --- | --- | --- |
| D1 | **Repo-wide lint and format debt.** Repo-wide checks report pre-existing violations; contributors and CI must lint and format only changed files. Pay it down deliberately in a dedicated formatting-only PR, never mixed with behaviour changes. | `uv run ruff check .`, `uv run black --check .` |
| D2 | **`tourclient` is not in the coverage gate.** `--cov` covers `tourillon`, `tourctl` and `tourlib` only, so the entire client library's coverage is unmeasured. | `pyproject.toml` (`addopts`) |
| D3 | **Under-tested runtime internals.** The weakest modules include the peer pool, node lifecycle, transport session, phi-accrual detector and gossip bootstrapper — code paths where distributed bugs hide. | `uv run pytest --cov-report=term-missing` |
| D4 | **E2E relies on bounded polling.** `Journey.wait_for` polls with short sleeps and fixed budgets (`COMMAND_TIMEOUT`, `CONVERGENCE_TIMEOUT`, `SCENARIO_TIMEOUT`); these may be tight on loaded CI runners. Prefer waiting on observable state and keep the budgets reviewed. | `tests/e2e/journey.py` |
| D5 | **Shallow licence-header check.** `check_license_header.py` only looks for two substrings in the first 20 lines, so a mangled or duplicated header passes unnoticed — one such header was found and fixed in `tourillon/bootstrap/usecases/config.py`. Consider matching the full block. | `scripts/check_license_header.py` |
| D6 | **No type checker.** There is no mypy/pyright configuration or CI step, although the codebase is fully annotated and `.gitignore` already anticipates `.mypy_cache/`. | `pyproject.toml`, `.gitignore` |
| D7 | **Release stages and bundle validation disagree.** The release helper accepts `a`, `b`, and `rc` stages, but the bundle builder and installers reject those version formats. Align the supported formats before publishing these stages. | `scripts/release.py` (`VERSION_STAGES`), `scripts/bundle/build.py` (`_validate_version`), `scripts/bundle/install.sh`, `scripts/bundle/install.ps1` |

---

## E. Design questions to settle before implementing

These are not defects; they are decisions Tourillon has not made yet. Resolve them deliberately — do not copy another system's answer.

1. **Consistency API.** Do quorums stay raw integers, or does Tourillon expose named levels mapped to a replication factor?
2. **Conflict resolution.** Last-writer-wins by HLC is simple but loses concurrent updates. Does Tourillon need causality tracking, sibling values, or application-supplied merge?
3. **Repair strategy.** AE is the convergence point for read repair, handoff, joins, drains, and periodic cold reconciliation. Decide how future external triggers should enter this same durable-obligation and sweep path.
4. **Namespace lifecycle.** How is a namespace created, configured, and deleted, and what happens to data on deletion?
5. **Failure-domain model.** What labels does a node advertise, how do they reach other nodes through gossip, and how strictly does placement enforce them when constraints cannot be satisfied?
6. **Decommissioning.** What does a graceful leave guarantee — hand off all owned ranges before exiting, or just stop accepting writes?
7. **Tombstone lifetime.** When may a tombstone be collected without risking resurrection of deleted data?

---

## F. Robustness gaps (not defects, but load-bearing assumptions)

| # | Item | Evidence |
| --- | --- | --- |
| F1 | **No bound on accepted connections.** `max_in_flight` caps concurrent requests *per connection*, but nothing caps the number of connections, and it is not exposed in the node configuration — the default is always used. A single authorized client can therefore multiply the effective in-flight limit by opening more sockets. | `tourillon/core/transports/server.py:74-80`, `tourillon/core/transports/session.py:57` |
| F2 | **Read repair persistence tasks have no admission bound.** Each successful read that observes a divergence can create a background persistence task; the bounded AE queue applies only after persistence. | `tourillon/core/services/storage.py` (`get`, `_schedule_read_repair`) |
| F3 | **A small read quorum narrows read repair.** Once the quorum is met the remaining reads are cancelled, so replicas that had not yet answered are absent from the answer set and are not repaired even when stale. Client requests always use a quorum of at least 1; repair coverage increases with larger read quorums. | `tourillon/core/services/storage.py` (`_collect_reads`, `_repair_targets`) |
| F4 | **Equal record keys assume identical contents.** For the same address and HLC timestamp, storage keeps the first inserted record without comparing its contents. Different contents under the same key have no content-based tie-break. | `tourillon/core/models/storageschema.py` (`Key.to_bytes`), `tourillon/core/storage/session.py` (`put_record`), `tourillon/core/services/storage.py` (`_select_record`) |
