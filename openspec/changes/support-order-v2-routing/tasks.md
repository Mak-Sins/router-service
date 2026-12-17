# Tasks

## 1. V2 Envelope Validation

- [x] 1.1 Extend order-envelope validation to accept V1 and V2, enforce V2 fulfillment and delivery-address constraints, and retain non-retryable rejection of unsupported versions; add focused validator tests for valid V1/V2 and invalid V2/V3 cases, then run those tests.

## 2. RabbitMQ Routing Integration

- [ ] 2.1 Add Router-local V2 integration cases for online delivery, in-store delivery and pickup, unchanged downstream payload bytes, and invalid V2/V3 dead-lettering without HTTP calls or retries; run `OrderRoutingIntegrationTests` and confirm existing retry/timeout cases still pass.
