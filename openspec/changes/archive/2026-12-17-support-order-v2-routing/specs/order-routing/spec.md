# Spec Delta

## Purpose

Routes contract-valid food orders to the matching order-processing service while preserving the existing V1 contract and adding support for V2 fulfillment orders.

## ADDED Requirements

### Requirement: Router accepts and routes V1 and V2 orders
The Router SHALL accept contract-valid V1 and V2 orders and select the downstream Order Service using `orderType`.

#### Scenario: Existing V1 order is routed
- **WHEN** a contract-valid V1 `ONLINE` or `IN_STORE` order is received
- **THEN** the Router sends it to the matching Order Service

#### Scenario: V2 online delivery order is routed
- **WHEN** a contract-valid V2 `ONLINE` order with `DELIVERY` fulfillment is received
- **THEN** the Router sends it to the Online Order Service

#### Scenario: V2 in-store delivery or pickup order is routed
- **WHEN** a contract-valid V2 `IN_STORE` order with `DELIVERY` or `PICKUP` fulfillment is received
- **THEN** the Router sends it to the In-Store Order Service

### Requirement: Router validates V2 fulfillment data
The Router SHALL enforce the V2 fulfillment constraints: `ONLINE` orders use `DELIVERY`, `IN_STORE` orders use `DELIVERY` or `PICKUP`, and `DELIVERY` orders contain a supported delivery address.

#### Scenario: Online pickup order is invalid
- **WHEN** a V2 `ONLINE` order uses `PICKUP`
- **THEN** the Router rejects and dead-letters the order without calling an Order Service

#### Scenario: Delivery order has no supported address
- **WHEN** a V2 `DELIVERY` order has a missing or contract-invalid delivery address
- **THEN** the Router rejects and dead-letters the order without calling an Order Service

#### Scenario: In-store order has an unsupported fulfillment type
- **WHEN** a V2 `IN_STORE` order has a fulfillment type other than `DELIVERY` or `PICKUP`
- **THEN** the Router rejects and dead-letters the order without calling an Order Service

### Requirement: Router rejects invalid and unsupported order envelopes
The Router SHALL dead-letter malformed or contract-invalid V1/V2 orders and all unsupported schema versions without retrying them or calling either Order Service.

#### Scenario: Unsupported schema version is received
- **WHEN** an order has a schema version other than V1 or V2, including V3
- **THEN** the Router dead-letters it without retrying it or calling either Order Service

#### Scenario: Invalid V2 common fields are received
- **WHEN** a V2 order has an invalid UUID, timestamp, item list, product ID, or quantity
- **THEN** the Router dead-letters it without retrying it or calling either Order Service

### Requirement: Router preserves order payload and delivery failure handling
The Router SHALL forward valid order JSON bytes unchanged and retain its existing downstream timeout, retry, and dead-letter behavior.

#### Scenario: Valid V2 order is forwarded unchanged
- **WHEN** a contract-valid V2 order is routed
- **THEN** only the matching Order Service receives the original JSON bytes unchanged

#### Scenario: Downstream delivery fails
- **WHEN** an Order Service returns a retryable failure, a non-retryable failure, or exceeds the configured response timeout
- **THEN** the Router applies its existing retry classification, configured timeout, and dead-letter behavior without changing the order payload
