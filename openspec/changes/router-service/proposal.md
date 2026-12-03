# Proposal

## Why

The food-ordering system needs an independently deployable Router between RabbitMQ and the two Order Services. The Router must preserve orders across downstream failures and process crashes while dispatching each order type to the correct service.

## What Changes

- Add a Java 21/Spring Boot Router that consumes versioned order messages from RabbitMQ and synchronously forwards valid orders to the matching Order Service.
- Define validation, bounded transient retries, retry metadata, terminal dead-letter handling, and safe message acknowledgment behavior.
- Configure RabbitMQ topology, downstream URLs, timeouts, retry limits, and backoff through service configuration.
- Package the service in a non-root Java 21 container and document its configuration and operation.
- Verify routing and failure handling using platform-owned contract fixtures and RabbitMQ-backed tests.

This change does not modify the order contract, Order Service APIs, or the platform Compose configuration.

## Capabilities

### New Capabilities

- `order-routing`: Consume and validate orders, dispatch them synchronously by type, and safely retry or dead-letter failures without losing messages.

### Modified Capabilities

None.

## Impact

The Router consumes the platform RabbitMQ input topology, calls `POST /api/v1/orders` on the Online and In-Store Order Services, and owns its queue/exchange configuration, retry and dead-letter behavior, and Docker packaging. It depends on the platform-owned order schema and fixtures and will later be integrated through the platform Compose setup.
