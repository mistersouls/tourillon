Feature: Operate a real Tourillon database through its command-line tools
  Each scenario uses its own generated certificates, configurations and storage.
  Executables may be supplied independently or discovered on PATH.
  Explicit executables run outside the repository with an empty PATH and no
  Python, virtual-environment or dynamic-library search overrides.
  Their locale is forced to C to verify Unicode independently of the host locale.
  Portable executables must include their complete runtime bundle.
  Use --journey-artifacts DIR to retain per-scenario Markdown reports and runtime
  logs.
  Exported files exclude generated configuration, certificates and private keys.

  Scenario: Join a second node and preserve data through routing and mutations
    Given an authorized single-node database
    And reference data written before any other node joins
    When I configure and start node B and request that it join node A
    Then both nodes converge to the same stable ready membership
    And I can page through both members from the observer of my choice
    And comparing the two peer addresses reports matching membership
    And pre-join data including transferred partitions is readable through both nodes
    When I write through B, update through A and delete through B
    Then both nodes return the exact surviving values and no deleted value

  Scenario: Repeated overwrites keep a bounded identical history on every replica
    Given an authorized single-node database
    When I configure and start node B and request that it join node A
    Then both nodes converge to the same stable ready membership
    When I overwrite the same key five times alternating between A and B
    Then both nodes return the last overwrite
    And after stopping both nodes each replica stores the same two newest versions

  Scenario: Restart preserves identity, values and deletions
    Given an authorized single-node database
    And a surviving value and a deleted value
    When I stop and restart the node using the same configuration and storage
    Then the node retains its identity, ring tokens, surviving value and deletion

  Scenario: Inspect empty partition roots through the operator commands
    Given an authorized single-node database
    When I list and inspect partition zero through the observer
    Then the partition list includes empty partition zero
    And the partition detail reports its single replica as not comparable

  Scenario: Explain a key without reading or writing it
    Given an authorized single-node database
    When I explain a typed key through the observer peer address
    Then the placement identifies the observer and partition

  Scenario: Inspect complete ring tokens through the observer
    Given an authorized single-node database
    When I list the first two virtual nodes through the observer
    Then the token column shows both complete tokens in ring order

  Scenario: Compare two independent membership views without changing either
    Given an authorized single-node database
    When I start a second node without joining the first
    Then comparing their peer addresses pages through their distinct members
    And comparison with a stopped observer reports an incomplete result

  Scenario: Synchronize membership between two explicit peer addresses
    Given an authorized single-node database
    When I start a second node without joining the first
    Then I can synchronize their membership from either explicit address

  Scenario: Run targeted replica anti-entropy between explicit peer addresses
    Given an authorized single-node database
    When I configure and start node B and request that it join node A
    Then both nodes converge to the same stable ready membership
    And I can reconcile a partition and a bucket from either explicit address
    And targeted anti-entropy rejects identical nodes and reports an unavailable peer

  Scenario: Inspect bucket cells through the operator commands
    Given an authorized single-node database
    When I list and inspect an empty bucket through the observer
    Then the bucket list reports no observed buckets
    And the bucket detail reports its single replica as absent

  Scenario: Inspect versions through the operator commands
    Given an authorized single-node database
    When I list and inspect an absent version through the observer
    Then the version list reports no observed versions
    And the version detail reports no matching versions

  Scenario: Drain a node after joining a cluster
    Given two ready nodes configured for immediate handoff
    And a value written through the node to drain
    When I request the drain of that node and follow it until completion
    Then the drained node becomes idle and the other node retains the value

  Scenario: Reject draining the only node
    Given an authorized single-node database
    When I request the only node to drain
    Then the drain is rejected and the node stays ready

  Scenario: Typed values round trip without data loss
    Given an authorized single-node database
    When I write explicit string, Unicode, integer, boolean, JSON and binary file values
    Then every typed value is returned exactly with its original type

  Scenario: Namespaces isolate the same key
    Given an authorized single-node database
    When I write the same key in two namespaces and delete it from one
    Then only that namespace loses its value and the default namespace stays empty

  Scenario: An under-replicated write is resumable from the handle it returns
    Given an authorized single-node database
    When I write a value demanding more replicas than the database holds
    Then the write fails but the value is readable and the handle resumes it
    When I write with a quorum above the configured replication factor
    Then the write is rejected before the value is created

  Scenario: Invalid node configuration fails without leaving a server
    Given a generated node and authorized client configuration
    When I start the node with an invalid configuration
    Then startup fails explicitly and neither endpoint remains listening

  Scenario: An unreachable node produces a bounded explicit error
    Given a generated node and authorized client configuration
    When I probe the configured node without starting it
    Then the command fails within its deadline with an unreachable-node error

  Scenario: A client signed by an untrusted authority is rejected
    Given an authorized single-node database
    And a client that trusts the server but is signed by a different authority
    When the untrusted client probes both endpoints
    Then both requests fail and the authorized client can still use the database
