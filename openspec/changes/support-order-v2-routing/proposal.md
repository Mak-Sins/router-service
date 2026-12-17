# Proposal

## Why

The Order Generator now publishes schema V2 orders, but the Router rejects every version other than V1. This prevents generated orders from reaching either Order Service, so the Router must validate and route V2 while preserving existing V1 behavior.

## What Changes

- Add validation for the canonical V2 order contract, including fulfillment type and delivery-address constraints.
- Continue routing valid V1 and V2 orders by `orderType`, forwarding the original JSON bytes unchanged.
- Keep invalid or unsupported versions on the existing non-retryable dead-letter path; preserve current retry and timeout behavior for downstream failures.
- Do not add V3 or location-aware routing.

## Capabilities

### New Capabilities

- `order-routing`: route valid V1 and V2 orders to the matching Order Service and reject invalid or unsupported envelopes.

### Modified Capabilities

None.

## Impact

The Router's order-envelope validator and RabbitMQ routing integration tests will change. The canonical platform contract and its fixtures are the validation reference. No downstream API, RabbitMQ topology, HTTP timeout, retry policy, or persistence behavior changes. Existing V1 support remains for compatibility; V3 remains unsupported.
