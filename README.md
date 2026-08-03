# CQRS & Event-Driven Analytics System

This repository implements a complete e-commerce analytics platform using the CQRS (Command Query Responsibility Segregation) pattern and an event-driven architecture.

The task is to build a multi-service system that separates transactional writes from analytical reads, uses RabbitMQ as the event broker, and stores analytics data in dedicated read-side tables. It also includes the Transactional Outbox pattern so that order creation and event generation happen in the same database transaction.

Key objectives:
- Build a Command Service to handle writes (`products`, `orders`, `order_items`).
- Persist domain events to an `outbox` table atomically with the write model.
- Build an Outbox Poller to publish events to RabbitMQ reliably.
- Build a Consumer Service to update analytic materialized views from `OrderCreated` events.
- Build a Query Service that serves precomputed analytics from the read database.
- Provide a sync-status endpoint to expose eventual consistency lag.

## Architecture
- `command-service`: REST API for writes and transactional order creation.
- `query-service`: REST API for analytics reads using denormalized read views.
- `consumer-service`: RabbitMQ consumer that updates read-side materialized views.
- `write_db`: PostgreSQL for command write model and outbox.
- `read_db`: PostgreSQL for read model and analytics tables.
- `broker`: RabbitMQ for event delivery.

## How to run
1. Copy `.env.example` to `.env` if you want local environment documentation.
2. From the repository root run:
   ```bash
   docker-compose up --build
   ```
3. Wait for services to become healthy.

## Endpoints
- `POST /api/products` → create a product.
- `POST /api/orders` → create an order and write an outbox event.
- `GET /api/analytics/products/:productId/sales`
- `GET /api/analytics/categories/:category/revenue`
- `GET /api/analytics/customers/:customerId/lifetime-value`
- `GET /api/analytics/sync-status`

## Design notes
- `command-service` writes `orders`, `order_items`, and `outbox` in one transaction.
- `consumer-service` is idempotent by tracking `processed_events`.
- `query-service` reads from optimized analytics tables, not normalized order tables.
- Docker Compose uses healthchecks and `depends_on` conditions.

## Important trade-offs
- Using separate PostgreSQL databases for write/read improves logical separation.
- The consumer acknowledges only after successful read-model updates.
- The outbox poller updates `published_at` only after publishing.
