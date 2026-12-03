# Spec Delta

## Purpose

Defines how the Router consumes food orders, dispatches valid messages to the appropriate Order Service, and safely retries or dead-letters deliveries that cannot be completed.

## ADDED Requirements

### Requirement: Router dispatches valid orders by order type
The Router MUST validate supported version 1 orders and synchronously send the unchanged order body to exactly one matching Order Service.

#### Scenario: Online order is routed
- **WHEN** the Router consumes a valid version 1 order with `orderType` `ONLINE`
- **THEN** it sends the order to the Online Order Service at `POST /api/v1/orders` and does not call the In-Store Order Service

#### Scenario: In-store order is routed
- **WHEN** the Router consumes a valid version 1 order with `orderType` `IN_STORE`
- **THEN** it sends the order to the In-Store Order Service at `POST /api/v1/orders` and does not call the Online Order Service

#### Scenario: Order Service confirms durable processing
- **WHEN** the selected Order Service returns `200 OK` or `201 Created`
- **THEN** the Router treats delivery as successful

### Requirement: Invalid orders are dead-lettered without service calls
The Router MUST treat malformed JSON, invalid required envelope data, unsupported schema versions, and unsupported order types as terminal failures without calling an Order Service or entering the retry path.

#### Scenario: Message is not valid JSON
- **WHEN** the Router consumes a message whose body is not valid JSON
- **THEN** it sends the original body to the dead-letter queue with a failure reason and the current retry count

#### Scenario: Message has an unsupported schema version or order type
- **WHEN** the Router consumes a JSON message with an unsupported schema version or order type
- **THEN** it sends the message to the dead-letter queue without calling either Order Service or retrying it

#### Scenario: Message has invalid required order data
- **WHEN** the Router consumes a supported-version message that fails required order-envelope validation
- **THEN** it sends the message to the dead-letter queue without calling either Order Service or retrying it

### Requirement: Router retries transient downstream failures with bounded attempts
The Router MUST retry downstream timeouts and HTTP `408`, `429`, and `5xx` responses through a persistent retry path, using a finite configured retry limit and backoff.

#### Scenario: Downstream timeout or retryable response occurs
- **WHEN** an Order Service times out or returns `408`, `429`, or `5xx` and retry publications remain
- **THEN** the Router schedules a retry using the configured backoff and honors a valid `Retry-After` value for `429` within configured bounds

#### Scenario: Retry limit is reached
- **WHEN** a transient downstream failure occurs after the configured retry publications have been exhausted
- **THEN** the Router sends the order to the dead-letter queue with the final retry count and a failure reason

### Requirement: Retry metadata survives retries and broker redelivery
The Router MUST maintain the integer `x-retry-count` across application retries and broker redelivery, incrementing it only when publishing an application-managed retry.

#### Scenario: First retry is published
- **WHEN** the Router retries a message with no `x-retry-count`
- **THEN** it publishes the retry with `x-retry-count` set to `1`

#### Scenario: Retry message is redelivered by RabbitMQ
- **WHEN** RabbitMQ redelivers a message that already has an `x-retry-count`
- **THEN** the Router preserves that count and does not increment it solely because of broker redelivery

#### Scenario: Retry metadata is invalid
- **WHEN** the Router consumes a message with a negative or otherwise invalid `x-retry-count`
- **THEN** it dead-letters the message instead of resetting or ignoring the retry budget

### Requirement: Router dead-letters non-retryable downstream failures
The Router MUST dead-letter downstream non-retryable `4xx` responses without retrying and include a stable concise `x-failure-reason` and the current `x-retry-count`.

#### Scenario: Order Service returns a non-retryable client error
- **WHEN** an Order Service returns a non-retryable `4xx` response
- **THEN** the Router dead-letters the order with diagnostic metadata and does not retry it

### Requirement: Router acknowledges source messages only after a confirmed outcome
The Router MUST manually acknowledge a source delivery only after successful Order Service processing or after the corresponding retry or dead-letter publication is confirmed and routable.

#### Scenario: Retry publication is confirmed and routable
- **WHEN** RabbitMQ confirms a retry publication and does not return it as unroutable
- **THEN** the Router acknowledges the original source delivery

#### Scenario: Dead-letter publication is confirmed and routable
- **WHEN** RabbitMQ confirms a dead-letter publication and does not return it as unroutable
- **THEN** the Router acknowledges the original source delivery

#### Scenario: Retry or dead-letter publication fails
- **WHEN** RabbitMQ does not confirm a retry or dead-letter publication, or returns it as unroutable
- **THEN** the Router does not acknowledge the original source delivery

#### Scenario: Router crashes after order persistence
- **WHEN** the Router crashes after an Order Service commits an order but before the Router acknowledges the source delivery
- **THEN** RabbitMQ may redeliver the message and the Order Service idempotency behavior prevents an additional order row

### Requirement: Router readiness reflects its ability to consume
The Router MUST report ready only when its required configuration is valid and it can connect to RabbitMQ for message consumption.

#### Scenario: Required broker configuration is unavailable
- **WHEN** the Router cannot establish its RabbitMQ connection or required configuration is invalid
- **THEN** its readiness endpoint reports not ready

#### Scenario: Router is configured and connected
- **WHEN** the Router has valid required configuration and an available RabbitMQ connection
- **THEN** its readiness endpoint reports ready
