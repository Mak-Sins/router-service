# Proposal

## Why

The Router currently accepts only order schema V1, so it cannot forward the new location-bearing V3 delivery orders. It must recognize the supported contract versions while preserving the existing routing and retry behavior.

## What Changes

- Validate V1, V2, and V3 order envelopes, including V3 delivery-location constraints.
- Continue routing by `orderType` and forwarding the original JSON body unchanged to the matching Order Service.
- Keep invalid or unsupported messages on the existing non-retryable dead-letter path.

## Capabilities

### New Capabilities

- `order-routing`: route valid supported order versions to the matching Order Service.

### Modified Capabilities

None.

## Impact

Router envelope validation and its contract-fixture/integration tests. HTTP timeouts, downstream retry rules, RabbitMQ topology, and dead-letter behavior remain unchanged.
