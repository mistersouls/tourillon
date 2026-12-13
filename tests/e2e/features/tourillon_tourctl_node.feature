Feature: tourctl node commands
  End-to-end behaviors for tourctl node status and node join commands.

  Scenario: Display help for tourctl node status
    When I request help for the tourctl node status command
    Then the node command returns help text

  Scenario: Display help for tourctl node join
    When I request help for the tourctl node join command
    Then the node command returns help text

  Scenario: Start a node with tourillon and report its status with tourctl
    Given a CA has been generated for tourctl node commands
    And node and client configs have been generated for a running node command target
    And a tourillon node is running for node commands
    When I run the tourctl node status command against peer endpoint
    Then the node status command exits with zero code
    And the node status output reports the running node in phase "READY"

  Scenario: Inspect a node identity with tourctl
    Given a CA has been generated for tourctl node commands
    And node and client configs have been generated for a running node command target
    And a tourillon node is running for node commands
    When I run the tourctl node info command against peer endpoint
    Then the node info command exits with zero code
    And the node info output reports the running node

  Scenario: A node waiting for a join reports its idle status
    Given a CA has been generated for tourctl node commands
    And node and client configs have been generated for a running node command target
    And a tourillon node is waiting for a join
    When I run the tourctl node status command against peer endpoint
    Then the node status command exits with zero code
    And the node status output reports the running node in phase "IDLE"

  Scenario: A ready node rejects a repeated join
    Given a CA has been generated for tourctl node commands
    And node and client configs have been generated for a running node command target
    And a tourillon node is running for node commands
    When I run the tourctl node join command against peer endpoint
    Then the node join command rejects the ready node
