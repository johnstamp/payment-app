# Event-Driven E-Commerce Microservices

A demonstration of event-driven microservices architecture implementing the Saga choreography pattern with compensation logic.

## Overview

This project demonstrates a distributed order processing system built with Spring Boot and Apache Kafka. It showcases key distributed systems patterns including event-driven architecture, saga choreography, idempotency handling, and compensating transactions.

## Architecture

The system consists of three independent microservices communicating via Kafka events:

```
┌──────────────┐    order-created     ┌──────────────┐   payment-completed   ┌──────────────┐
│    Order     │──────────────────────>│   Payment    │──────────────────────>│ Fulfillment  │
│   Service    │                       │   Service    │                       │   Service    │
│  (Port 8080) │<──────────────────────│  (Port 8081) │<──────────────────────│  (Port 8082) │
└──────────────┘   payment-failed      └──────────────┘  fulfillment-failed   └──────────────┘
       │             refund-payment            │
       └───────────────────────────────────────┘
```

### Order Service
- Exposes REST API for order creation and status checking
- Orchestrates the overall order saga flow
- Tracks order state through lifecycle (PENDING → PAYMENT_COMPLETED → COMPLETED/FAILED)
- Handles compensation by publishing refund events on fulfillment failure
- **Database:** orderdb (PostgreSQL)

### Payment Service
- Processes payments with idempotency guarantees
- Prevents duplicate payments using unique constraints on orderId
- Handles refund requests for failed orders
- Can simulate payment failures for testing
- **Database:** paymentdb (PostgreSQL)

### Fulfillment Service
- Processes order fulfillment after successful payment
- Can simulate out-of-stock failures
- Publishes fulfillment status events
- **Database:** fulfillmentdb (PostgreSQL)

## Tech Stack

- **Java 21** - Latest LTS version
- **Spring Boot 4.0.3** - Microservices framework
- **Apache Kafka** - Event streaming platform
- **PostgreSQL** - Database per service
- **Docker Compose** - Container orchestration
- **Maven** - Build tool (multi-module project)

## Key Patterns Implemented

### 1. Saga Choreography Pattern
Each service publishes domain events and reacts to events from other services. No central orchestrator - the saga emerges from service interactions.

### 2. Idempotency Handling
Payment Service uses unique database constraints on `orderId` to prevent duplicate payments. Checks for existing payments before processing.

### 3. Compensating Transactions
When fulfillment fails after successful payment, the system:
- Publishes `fulfillment-failed` event
- Order Service triggers compensation by publishing `refund-payment`
- Payment Service processes refund
- Order status updated to `FULFILLMENT_FAILED`

### 4. Event Ordering
Kafka partition keys (`orderId`) ensure all events for the same order are processed in order within the same partition.

### 5. State Machine Validation
Order Service validates state transitions to prevent invalid flows (e.g., cannot complete fulfillment unless payment succeeded).

### 6. Async API Pattern
- Order creation returns `202 Accepted` (not `200 OK`)
- Client polls `GET /orders/{id}/status` to track progress
- Acknowledges asynchronous processing

### 7. Hexagonal Architecture
Services use clean separation:
- **Domain** - Business entities
- **Service** - Business logic
- **Adapters** - Kafka consumers/producers, REST controllers
- **Repository** - Data persistence

## Prerequisites

- **Java 21** installed
- **Docker & Docker Compose** installed
- **Maven** (or use included `mvnw`)

## Getting Started

### 1. Clone the repository
```bash
git clone <repository-url>
cd payment-app
```

### 2. Start infrastructure (Kafka, PostgreSQL)
```bash
docker-compose up -d
```

This starts:
- Kafka (port 9092)
- Zookeeper (port 2181)
- PostgreSQL (port 5432) with 3 databases: orderdb, paymentdb, fulfillmentdb

### 3. Build all services
```bash
mvn clean install -DskipTests
```

### 4. Start each service (in separate terminals)

**Order Service:**
```bash
cd order-service
mvn spring-boot:run
```

**Payment Service:**
```bash
cd payment-service
mvn spring-boot:run
```

**Fulfillment Service:**
```bash
cd fulfillment-service
mvn spring-boot:run
```

### 5. Verify services are healthy
```bash
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
```

All should return `{"status":"UP"}` with database details.

## Testing the System

### Success Flow

**1. Create an order:**
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "customer-123"}'
```

Response (202 Accepted):
```json
{
  "orderId": "abc-123-def",
  "customerId": "customer-123",
  "status": "PENDING"
}
```

**2. Check order status:**
```bash
curl http://localhost:8080/api/orders/abc-123-def/status
```

Status progression:
- `PENDING` → `PAYMENT_COMPLETED` → `COMPLETED`

**3. Verify in databases:**
- **orderdb.orders**: status = `COMPLETED`
- **paymentdb.payments**: status = `COMPLETED`
- **fulfillmentdb.fulfillments**: status = `PROCESSING`

### Payment Failure Flow

**1. Create order with customer ID starting with "fail":**
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "fail-customer-456"}'
```

**2. Check status:**
```bash
curl http://localhost:8080/api/orders/{orderId}/status
```

Result: `PAYMENT_FAILED` - order stops here, no fulfillment attempted.

### Fulfillment Failure with Compensation Flow

**1. Create order with customer ID ending with "outofstock":**
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "customer-outofstock"}'
```

**2. Check status:**
```bash
curl http://localhost:8080/api/orders/{orderId}/status
```

Result: `FULFILLMENT_FAILED`

**3. Verify compensation:**
- **orderdb.orders**: status = `FULFILLMENT_FAILED`
- **paymentdb.payments**: status = `REFUNDED` (compensating transaction executed)
- Payment was successful but refunded due to fulfillment failure

**Event Flow:**
```
order-created → payment-completed → fulfillment-failed → refund-payment → (refund processed)
```

## Monitoring

Each service exposes Spring Boot Actuator endpoints:

### Health Checks
- http://localhost:8080/actuator/health (Order)
- http://localhost:8081/actuator/health (Payment)
- http://localhost:8082/actuator/health (Fulfillment)

### Metrics
- http://localhost:8080/actuator/metrics
- http://localhost:8081/actuator/metrics
- http://localhost:8082/actuator/metrics

Health checks include:
- Database connectivity
- Disk space
- Liveness/Readiness probes (Kubernetes-ready)

## Project Structure

```
payment-app/
├── order-service/          # Order orchestration service
├── payment-service/        # Payment processing service
├── fulfillment-service/    # Fulfillment service
├── docker-compose.yml      # Infrastructure setup
├── init-db.sql            # Database initialization
└── pom.xml                # Parent Maven POM
```

Each service follows the same structure:
```
service/
├── src/main/java/
│   └── com.john_robert.{service}/
│       ├── domain/         # Entities
│       ├── repository/     # Data access
│       ├── service/        # Business logic
│       ├── controller/     # REST endpoints
│       └── kafka/
│           ├── consumer/   # Event listeners
│           ├── producer/   # Event publishers
│           └── events/     # Event DTOs
└── src/main/resources/
    └── application.properties
```

## API Reference

### Order Service (Port 8080)

**Create Order**
```
POST /api/orders
Content-Type: application/json

{
  "customerId": "string"
}

Response: 202 Accepted
{
  "orderId": "uuid",
  "customerId": "string",
  "status": "PENDING"
}
```

**Get Order Status**
```
GET /api/orders/{orderId}/status

Response: 200 OK
{
  "orderId": "uuid",
  "customerId": "string",
  "status": "PENDING|PAYMENT_COMPLETED|COMPLETED|PAYMENT_FAILED|FULFILLMENT_FAILED"
}
```

## Troubleshooting

**Services can't connect to Kafka:**
```bash
docker-compose restart kafka
```

**Database connection errors:**
```bash
docker-compose down -v
docker-compose up -d
```

**Poison messages in Kafka (deserialization errors):**
```bash
docker-compose restart kafka  # Wipes topics in this setup
```

## Future Enhancements

Potential additions for production readiness:
- Distributed tracing with correlation IDs (Zipkin/Jaeger)
- Dead letter queues for failed events
- Event replay capability
- API Gateway
- Service discovery (Eureka/Consul)
- Circuit breakers (Resilience4j)
- Integration tests with Testcontainers
- Kubernetes deployment manifests

## License

This is a demonstration project for educational purposes.
