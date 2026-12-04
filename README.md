# Router Service

The Router consumes orders from RabbitMQ, validates each order, and synchronously forwards it to the Online or In-Store Order Service. It acknowledges an input only after downstream success or a confirmed, routable retry/dead-letter publication.

## Build and run

Build the Java 21 image from this directory:

```sh
docker build -t router-service:local .
```

Provide the required connection values through the runtime environment, then run the container on a network that can reach RabbitMQ and both Order Services:

```sh
docker run --rm --name router-service \
  --publish 8080:8080 \
  --env RABBITMQ_USER \
  --env RABBITMQ_PASSWORD \
  --env ONLINE_ORDER_SERVICE_URL \
  --env IN_STORE_ORDER_SERVICE_URL \
  router-service:local
```

Set those variables in the environment where Docker runs. For Docker Compose networks, use the service DNS names, such as `rabbitmq`, `online-order-service`, and `in-store-order-service`. Do not put credentials in this repository or in the image.

## Configuration

The service fails startup if required credentials or destination URLs are missing or invalid.

| Environment variable | Default | Description |
| --- | --- | --- |
| `RABBITMQ_HOST` | `rabbitmq` | RabbitMQ hostname |
| `RABBITMQ_PORT` | `5672` | RabbitMQ port |
| `RABBITMQ_USER` | Required | RabbitMQ username |
| `RABBITMQ_PASSWORD` | Required | RabbitMQ password |
| `RABBITMQ_CONNECTION_TIMEOUT` | `2s` | RabbitMQ connection timeout |
| `RABBITMQ_PUBLISHER_CONFIRM_TIMEOUT` | `5s` | Maximum wait for a publish confirm |
| `ONLINE_ORDER_SERVICE_URL` | Required | Base URL for the Online Order Service |
| `IN_STORE_ORDER_SERVICE_URL` | Required | Base URL for the In-Store Order Service |
| `ROUTER_HTTP_CONNECT_TIMEOUT` | `1s` | Downstream HTTP connection timeout |
| `ROUTER_HTTP_RESPONSE_TIMEOUT` | `3s` | Downstream HTTP response timeout |
| `ROUTER_MAX_RETRIES` | `3` | Maximum application-managed retries |
| `ROUTER_RETRY_DELAY_TIERS` | `1s,5s,15s,30s,60s` | Increasing retry delay tiers |
| `ROUTER_RETRY_AFTER_MAX` | `60s` | Maximum honored `Retry-After` delay |

### RabbitMQ topology

Topology names are configurable. Retry queue count must match the number of configured delay tiers.

| Environment variable | Default |
| --- | --- |
| `ROUTER_INPUT_EXCHANGE` | `orders.input.exchange` |
| `ROUTER_INPUT_ROUTING_KEY` | `orders.input` |
| `ROUTER_INPUT_QUEUE` | `orders.input` |
| `ROUTER_RETRY_EXCHANGE` | `orders.retry.exchange` |
| `ROUTER_RETRY_QUEUES` | `orders.retry.1s,orders.retry.5s,orders.retry.15s,orders.retry.30s,orders.retry.60s` |
| `ROUTER_DEAD_LETTER_EXCHANGE` | `orders.dead-letter.exchange` |
| `ROUTER_DEAD_LETTER_ROUTING_KEY` | `orders.dead-letter` |
| `ROUTER_DEAD_LETTER_QUEUE` | `orders.dead-letter` |

The first three retry delays (1, 5, and 15 seconds) are used for the default three-retry budget. The additional tiers allow `Retry-After` values to be rounded up without retrying earlier than requested, capped at 60 seconds by default.

## Readiness

The readiness endpoint reports healthy only when configuration is valid and the Router can connect to RabbitMQ. Downstream Order Service availability does not affect readiness; transient downstream failures use the retry policy.

```sh
curl --fail http://localhost:8080/actuator/health/readiness
```

## Metrics

The Router exposes Spring runtime and HTTP metrics, plus Prometheus-format metrics, through Actuator:

```sh
curl --fail http://localhost:8080/actuator/prometheus
```

The delivery metrics use bounded labels only:

- `food_order_delivery_total` counts confirmed `success`, `retry`, and `dead_letter` outcomes by `order_type`, `outcome`, and `failure_category`.
- `food_order_delivery_duration_seconds` records downstream HTTP attempt latency by `order_type` and exports histogram buckets for percentile queries.

Order IDs, product IDs, payload values, raw status codes, and exception messages are not metric labels. Only the `health` and `prometheus` Actuator endpoints are exposed.
