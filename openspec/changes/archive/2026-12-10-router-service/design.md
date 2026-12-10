# Design

## Context

The Router repository has no application code yet. The parent workspace's `food-ordering-mvp` plan is the source for the service boundaries and delivery semantics; the platform repository owns the order schema and local RabbitMQ/PostgreSQL environment. The Online and In-Store Order Services expose `POST /api/v1/orders`, return `201` for a committed new order and `200` for an equivalent replay, and enforce idempotency by `orderId`.

## Goals / Non-Goals

**Goals:**

- Route supported orders to exactly one configured destination.
- Preserve at-least-once delivery across downstream and broker failures.
- Keep retry attempts bounded and diagnostic metadata stable across broker redelivery.
- Make topology and operational limits configurable, with documented safe defaults.

**Non-Goals:**

- Provide exactly-once delivery, order status, or a result channel to the Client.
- Change the shared contract, Order Service APIs, or platform Compose configuration.
- Implement automated DLQ redrive, Prometheus/Grafana instrumentation, graceful shutdown, or business processing.

## Decisions

### Spring AMQP consumer and synchronous HTTP client

Use Java 21 and Spring Boot with Spring AMQP. Consume with manual acknowledgments so the Router controls when an input delivery is removed. Use Spring's synchronous HTTP client from the listener: each delivery makes one bounded HTTP call, and a reactive stack would add complexity without removing the need to wait for the Order Service result before acknowledging.

Parse and validate the raw message with Jackson while preserving its original bytes. For a valid message, forward those bytes as JSON to only the configured destination URL. Accept only `200` and `201` as completed processing; handle timeouts, `408`, `429`, and `5xx` as transient, and dead-letter other HTTP responses.

### Durable RabbitMQ topology and retry path

Declare durable direct exchanges and queues, with all topology names supplied through configuration. The default names are:

- Input: `orders.input.exchange`, routing key `orders.input`, queue `orders.input`
- Retry: `orders.retry.exchange`, queues `orders.retry.1s`, `orders.retry.5s`, `orders.retry.15s`, `orders.retry.30s`, and `orders.retry.60s`
- Dead letter: `orders.dead-letter.exchange`, routing key `orders.dead-letter`, queue `orders.dead-letter`

Use persistent messages and durable quorum queues for the input and retry path. Retry queues expire messages after their configured delay and dead-letter them back to the input exchange. Configure quorum-queue at-least-once dead-lettering for the retry queues so TTL-based return to the input path is not a best-effort transfer. The dead-letter queue is durable and retains the original message body and properties with diagnostic headers added.

The Router publishes retries and dead letters with mandatory routing and publisher confirms. It acknowledges the source only after the selected Order Service returns `200` or `201`, or after the retry/dead-letter publication is confirmed and not returned as unroutable. If a publication cannot be confirmed or is returned, leave the original delivery unacknowledged for RabbitMQ redelivery.

### Retry policy and metadata

Count retry publications, not the initial delivery. An absent `x-retry-count` means zero; increment it only when publishing a new application-managed retry. Broker redelivery preserves the received count. Use three retries by default, with backoff tiers of 1, 5, and 15 seconds. For a valid `Retry-After` on `429`, choose the greater of the backoff and requested delay, round up to the next configured delay tier, and cap it at 60 seconds. Other HTTP failures use the backoff tier for the next retry.

Treat a negative, non-integer, or otherwise invalid retry count as a terminal input error; preserve its original value for diagnosis rather than resetting it. Add a stable `x-failure-reason` code to terminal dead-letter messages. Do not put full order bodies or credentials in logs.

### Configuration and readiness

Read RabbitMQ connection credentials, topology names, Online and In-Store destination URLs, HTTP connect/response timeouts, retry limits, and delay tiers from environment-backed application configuration. Fail startup on missing required values or invalid limits. Initial defaults are a 1-second connect timeout, 3-second response timeout, three retry publications, delay tiers of 1/5/15/30/60 seconds, and a 60-second `Retry-After` cap.

Readiness requires valid configuration and a usable RabbitMQ connection. It does not depend on downstream HTTP services: temporary downstream outages are handled by the bounded retry policy and should not stop the Router from accepting broker deliveries.

### Verification

Use unit tests for message validation, response classification, retry-count parsing, and delay selection. Use a real RabbitMQ Testcontainers broker to verify topology, mandatory returns, publisher confirms, redelivery, and retry/DLQ behavior; use a controllable HTTP test server for downstream responses and timeouts. Read the canonical schema and fixtures from the sibling `food-ordering-platform` checkout in compatibility tests, following the Order Services' `FOOD_ORDERING_PLATFORM_DIR` convention.

## Risks / Trade-offs

- **A crash after downstream commit but before source acknowledgment causes a repeated HTTP call** -> The Order Services' `orderId` idempotency makes that delivery safe.
- **Confirming a publication before acknowledging the source can still produce duplicates after a crash** -> Preserve the original `orderId` and require idempotent downstream persistence.
- **Quorum queues use more broker resources than classic queues** -> Use them for the input and retry path where durable redelivery and at-least-once dead-letter transfer matter; keep the local single-node topology small.
- **Retry delay tiers can defer a `Retry-After` beyond its exact value** -> Round upward so the Router does not retry earlier than requested, and cap the delay at the documented maximum.
- **Repeated broker redelivery can occur while the broker cannot accept a retry/DLQ publication** -> Leave the source unacknowledged rather than discard it; alerting and operational metrics remain outside this change.

## Migration Plan

This is a new service with no Router-owned messages or data to migrate. Declare the configured topology on startup, deploy the Router after RabbitMQ and both Order Services are available, and verify readiness and routing before enabling the Client producer. To roll back, stop the Router and leave durable queues intact so messages remain available for a later deployment; do not purge queues as part of rollback.
