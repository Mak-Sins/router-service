# Spec Delta

## Purpose

Routes valid supported order contract versions to the matching Order Service while preserving message content and existing retry and dead-letter guarantees.

## ADDED Requirements

### Requirement: Router accepts supported order contract versions
The Router SHALL accept contract-valid order versions 1, 2, and 3 and select the downstream service using `orderType`.

#### Scenario: Version 1 online order is routed
- **WHEN** a valid version 1 ONLINE order is received
- **THEN** the Router sends it to the Online Order Service

#### Scenario: Version 2 in-store order is routed
- **WHEN** a valid version 2 IN_STORE order is received
- **THEN** the Router sends it to the In-Store Order Service

#### Scenario: Version 3 delivery order is routed
- **WHEN** a valid version 3 order with a supported simulated destination is received
- **THEN** the Router sends it to the service matching its `orderType`

#### Scenario: Unsupported or invalid order is dead-lettered
- **WHEN** an order has an unsupported schema version or fails its version's contract validation
- **THEN** the Router dead-letters it without retrying or calling either Order Service

### Requirement: Router preserves the validated order body
The Router SHALL forward the original JSON bytes to the selected Order Service after validating the order.

#### Scenario: Valid order is forwarded unchanged
- **WHEN** a supported valid order is delivered to the Router
- **THEN** the selected Order Service receives the same JSON bytes and no other Order Service is called

### Requirement: Router preserves existing delivery failure handling
The Router SHALL retain its configured HTTP timeout, retry classification, and dead-letter handling for downstream delivery failures.

#### Scenario: Downstream transient failure is retried
- **WHEN** an Order Service returns a retryable response or exceeds the configured response timeout
- **THEN** the Router applies its existing retry policy

#### Scenario: Downstream non-retryable failure is dead-lettered
- **WHEN** an Order Service returns a non-retryable response
- **THEN** the Router dead-letters the order without another retry
