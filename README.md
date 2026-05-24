# Ecommerce Order / Inventory Microservices

Production-shaped .NET 10 reference implementing **transactional outbox**, **at-least-once Kafka** consumption with an **idempotent inbox**, **Redis cache-aside**, and **Dapper** on SQL Server.

## Architecture

| Service | Role |
|---------|------|
| `Order.Api` | Accepts orders; writes `Orders` + `OutboxMessages` in one transaction |
| `Order.Worker` | Relays outbox → `order-events`; consumes `inventory-events` |
| `Inventory.Worker` | Consumes `order-events`; reserves stock; relays inventory outbox |
| `Inventory.Api` | Reads stock via Redis cache-aside |
| `Gateway.Api` | Ocelot reverse proxy to Order and Inventory APIs |

## Prerequisites

- .NET 10 SDK
- Local SQL Server
- Docker (Kafka + Redis)

## Infrastructure

```powershell
docker compose -f kafka.yml up -d
docker compose -f redis.yml up -d
# or: docker compose up -d
```

| Service | URL / Port |
|---------|------------|
| Kafka (host) | `localhost:29092` |
| Kafka UI | http://localhost:8080 |
| Redis | `localhost:6379` |
| RedisInsight | http://localhost:5540 |

## Database setup

Run against your local SQL Server instance:

```powershell
sqlcmd -S . -i scripts/sql/OrderDb.sql
sqlcmd -S . -i scripts/sql/InventoryDb.sql
```

Update connection strings in each project's `appsettings.Development.json` if needed.

### Seed product IDs

| Product | Id |
|---------|-----|
| WIDGET-001 (100 units) | `11111111-1111-1111-1111-111111111101` |
| GADGET-001 (25 units) | `11111111-1111-1111-1111-111111111102` |

## Run services

```powershell
dotnet build Ecommerce.slnx
dotnet run --project src/Order/Order.Worker
dotnet run --project src/Inventory/Inventory.Worker
dotnet run --project src/Order/Order.Api
dotnet run --project src/Inventory/Inventory.Api
dotnet run --project src/Gateway/Gateway.Api
```

| API | Base URL |
|-----|----------|
| Gateway (Ocelot) | http://localhost:5100 |
| Order | http://localhost:5101 |
| Inventory | http://localhost:5102 |

Use the gateway as the single entry point when both APIs are running; routes in `src/Gateway/Gateway.Api/ocelot.json` forward to the services above.

## Test flow

```powershell
# Place order via gateway (widget, qty 2)
curl -X POST http://localhost:5100/api/orders `
  -H "Content-Type: application/json" `
  -d '{"productId":"11111111-1111-1111-1111-111111111101","quantity":2}'

# Poll order status until Confirmed
curl http://localhost:5100/api/orders/{orderId}

# Read stock (cache-aside)
curl http://localhost:5100/api/products/11111111-1111-1111-1111-111111111101/stock
```

## At-least-once semantics

**Publishing:** API never calls Kafka directly. Outbox rows are relayed by workers; a crash after publish but before `Sent` may republish duplicates.

**Consuming:** Offsets commit only after the inbox + business transaction succeeds. `ProcessedEvents.EventId` deduplicates replays.

**DLQ:** After `Kafka:MaxConsumeRetries` failures, messages go to `*.dlq` topics.

## Health

- Gateway: http://localhost:5100/health/order, http://localhost:5100/health/inventory
- Order API: http://localhost:5101/health
- Inventory API: http://localhost:5102/health

## Solution structure

```
src/
  Shared/Ecommerce.Contracts|Ecommerce.Messaging|Ecommerce.Resilience
  Gateway/Gateway.Api
  Order/Order.Api|Application|Infrastructure|Worker
  Inventory/Inventory.Api|Application|Infrastructure|Worker
scripts/sql/
```
