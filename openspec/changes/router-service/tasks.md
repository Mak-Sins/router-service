# Tasks

## 1. Service Scaffold and Configuration

- [x] 1.1 Create the Java 21/Spring Boot Maven service and Maven Wrapper on the Router feature branch; verify the project builds and the application context starts.
- [x] 1.2 Add environment-based RabbitMQ connection, destination URL, timeout, retry, topology, and readiness configuration with validation; verify invalid or missing required values fail startup and readiness is healthy only with valid configuration and a usable broker connection.

## 2. RabbitMQ Topology and Delivery Control

- [x] 2.1 Declare the configured durable input, retry, and dead-letter exchanges and quorum queues, including retry TTL/dead-letter routing with at-least-once transfer; verify RabbitMQ integration tests observe the expected bindings and persistent topology.
- [x] 2.2 Implement manual source acknowledgments and mandatory retry/DLQ publishing with publisher-confirm and returned-message handling; verify a source is acknowledged only after a confirmed, routable publication and remains unacknowledged when publishing fails or is unroutable.

## 3. Order Validation and Synchronous Routing

- [x] 3.1 Validate JSON and the supported version 1 order envelope using platform-owned contract fixtures; verify malformed JSON, invalid required fields, unsupported versions/types, and invalid retry metadata go directly to the DLQ without downstream HTTP calls or retry publication.
- [x] 3.2 Forward the unchanged valid order body to exactly one configured destination based on `orderType`; verify online and in-store requests reach only their matching endpoint, and `200`/`201` responses complete and acknowledge the source delivery.

## 4. Bounded Downstream Retries

- [ ] 4.1 Add configured HTTP connect/response timeouts and classify timeouts, `408`, `429`, and `5xx` as transient while treating other unexpected responses as terminal; verify response classification and timeout behavior with a controllable HTTP test server.
- [ ] 4.2 Implement the three-retry default with 1/5/15-second backoff, bounded delay tiers through 60 seconds, and valid `Retry-After` handling for `429`; verify retry counts, delay selection, exhaustion, and that broker redelivery does not itself increment the count.

## 5. Dead-Letter Diagnostics and End-to-End Reliability

- [ ] 5.1 Add stable `x-failure-reason` values and preserve the original message body and diagnostic headers for invalid input, non-retryable `4xx`, and exhausted retries; verify each terminal path publishes the expected metadata.
- [ ] 5.2 Exercise the complete delivery lifecycle with RabbitMQ and downstream test servers, including confirmed/routable retry and DLQ publication, publication failure, broker redelivery, and downstream commit before source acknowledgment; verify no source is lost and duplicate delivery remains safe through Order Service idempotency.

## 6. Container Packaging and Runbook

- [ ] 6.1 Add a multi-stage Java 21 Dockerfile and `.dockerignore`, run as a non-root user, and document build/run configuration, topology settings, retry defaults, and readiness; verify the image builds, the container runs as non-root, and readiness passes against RabbitMQ.
