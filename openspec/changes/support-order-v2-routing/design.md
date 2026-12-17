# Design

## Context

See `proposal.md` for motivation. `OrderEnvelopeValidator` currently validates common V1 fields and rejects other schema versions. `OrderRoutingIntegrationTests` already verifies V1 routing, byte-preserving forwarding, retries, and dead-letter behavior using RabbitMQ and downstream HTTP test doubles. The Order Services already accept V2.

## Goals / Non-Goals

**Goals:**
- Extend the existing validation path for V2 without changing routing, payload forwarding, or delivery-failure handling.
- Test both supported order types and their V2 fulfillment constraints against the canonical V2 contract.

**Non-Goals:**
- Add V3 or location-aware behavior, modify the platform contract repository, or alter the Order Service APIs.
- Add runtime schema loading or a new validation dependency.

## Decisions

- Extend `OrderEnvelopeValidator` with version-specific V2 checks while retaining the current common-field checks and V1 behavior. This keeps validation before downstream HTTP delivery and avoids a new runtime dependency; loading JSON Schema dynamically would add complexity without improving the Router's existing synchronous flow.
- Use `order-v2.schema.json` as the source for V2 field values and constraints. Add Router-local integration cases because the platform checkout currently has V1 fixtures only; do not broaden this service change by editing the platform repository.
- Validate the V2 fulfillment rules by order type: online orders require `DELIVERY`; in-store orders allow `DELIVERY` or `PICKUP`; delivery requires a supported city, street, and house number. Match the current downstream validators' rejection of extra delivery-address properties so that orders accepted by the Router are not predictably rejected for that reason downstream.
- Continue routing on `orderType` and forwarding the original byte array. Parsing is for validation only; the original payload remains the body for success and retry/dead-letter publication.
- Keep invalid V2 and unsupported versions, including V3, on the existing non-retryable dead-letter path. Leave HTTP timeouts and downstream retry classification unchanged.

## Risks / Trade-offs

- [Risk] The canonical V2 JSON Schema does not explicitly prohibit extra delivery-address properties, while both Order Service validators currently reject them. → Match deployed downstream behavior in the Router for this change and keep the discrepancy visible for a future contract-alignment change.
- [Risk] Router V2 validation could diverge from the canonical contract. → Cover valid and invalid V2 cases in integration tests using values from the canonical schema, alongside the existing V1, retry, and dead-letter tests.
- [Risk] Sending V2 orders before the updated Router is deployed causes them to be dead-lettered by the current version. → Deploy the Router update before enabling or restarting V2 order generation.

## Migration Plan

Deploy the updated Router first; it continues to accept V1 while adding V2. Confirm both Order Services are running versions that accept V2, then rebuild and enable the Order Generator. To roll back the Router, first stop V2 generation and drain or quarantine V2 messages before deploying the V1-only Router.
