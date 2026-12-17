# Design

## Context

The Router currently validates only the V1 envelope and forwards the original message bytes over HTTP. Its integration tests already use platform fixtures and verify routing, retries, and dead letters. See `proposal.md` for motivation and `specs/order-routing/spec.md` for behavior.

## Goals / Non-Goals

**Goals:**
- Accept contract-valid order V1/V2/V3 messages and keep current routing semantics.
- Preserve the body and all existing delivery failure handling.

**Non-Goals:**
- Adding a new runtime dependency or downloading schemas at runtime.
- Changing queue topology, downstream endpoints, timeouts, or retry policy.

## Decisions

- Extend the existing envelope validator with version-specific checks for the canonical required fields and fulfillment/location constraints. Keep validation synchronous before any HTTP call; use the platform fixtures in tests to prevent divergence without adding a runtime schema-loading dependency.
- Continue selecting the destination from `orderType` and forwarding the original byte array. Parsing for validation must not reserialize or mutate the order.
- Treat invalid and unsupported contract versions as non-retryable, preserving the existing dead-letter path and failure-reason header.
- Keep HTTP 4xx responses non-retryable. Thus a V2 delivery rejected by an Order Service after cutover follows the existing dead-letter path.

## Risks / Trade-offs

- [Risk] Manual validation may diverge from the canonical JSON Schema → Add fixture-driven tests for valid/invalid V1, V2, and V3 payloads.
- [Risk] Router may be deployed before an Order Service that accepts V3 → Deploy compatible downstream services first and only then enable V3 generation.

## Migration Plan

Deploy platform contract files and compatible Order Services first, then deploy the Router accepting V3, and finally enable V3 traffic from the generator. To roll back, stop V3 generation and drain/quarantine V3 messages before reverting Router validation; do not send V3 orders to an older Router.
