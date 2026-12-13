# Transactional Outbox Pattern + Idempotent Consumer in .NET

A runnable C# / .NET 8 reference project demonstrating how to eliminate the **dual-write problem** between a relational database and a message broker using the **Transactional Outbox Pattern**, a polling **`BackgroundService` relay**, and an **idempotent consumer** with SQL deduplication.

This repository is the companion codebase to [**The Outbox Pattern in .NET: Never Lose or Duplicate an Event Again**](https://pkey.info/knowledge-base/the-outbox-pattern-in-net-never-lose-or-duplicate-an-event-again/) and [**Idempotent Message Consumers in .NET**](https://pkey.info/knowledge-base/idempotent-message-consumers-in-net-a-practical-guide-to-exactly-once-delivery-that-doesnt-exist/) by [**PKey**](https://pkey.info/).

## Architecture

```text
+-----------------------+      +-----------------------+      +-------------+      +--------------------+
| OrderService          | ---> | OutboxMessages table  | ---> | OutboxRelay | ---> | Message Broker     |
| (single DB tx:        |      | (filtered index on    |      | (polls +    |      | (RabbitMQ / Kafka) |
|  Orders + Outbox)     |      |  ProcessedAtUtc NULL) |      |  publishes) |      +---------+----------+
+-----------------------+      +-----------------------+      +-------------+                |
                                                                                             v
                                                                               +---------------------------+
                                                                               | IdempotentOrderConsumer   |
                                                                               | (ProcessedMessages dedupe |
                                                                               |  ON CONFLICT DO NOTHING)  |
                                                                               +---------------------------+
```

## What is included

- `src/OutboxDemo/SchemaInitializer.cs` — creates `Orders`, `OutboxMessages` (with a filtered index `IX_OutboxMessages_Unprocessed`), `ProcessedMessages`, and `InventoryReservations` tables in SQLite.
- `src/OutboxDemo/OrderService.cs` — atomic write of the order row and `OutboxMessages` row inside one `BeginTransactionAsync` boundary.
- `src/OutboxDemo/OutboxRelay.cs` — `BackgroundService` polling unprocessed outbox rows, publishing to `IBrokerPublisher`, marking `ProcessedAtUtc`, and supporting retention cleanup (`PurgeProcessedBeforeAsync`).
- `src/OutboxDemo/IdempotentOrderConsumer.cs` — consumer-side deduplication using `ProcessedMessages` (`ON CONFLICT(MessageId) DO NOTHING`) inside the downstream business transaction.
- `tests/OutboxDemo.Tests/OutboxPatternTests.cs` — xUnit integration tests verifying:
  1. Atomic rollback of both `Orders` and `OutboxMessages` on failure before commit.
  2. Happy-path publish and consumer processing.
  3. **Crash after broker publish before `ProcessedAtUtc` ack** → duplicate redelivery → safely deduplicated to **1** downstream `InventoryReservations` record.
  4. Retention purge of processed outbox rows.

## Requirements

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)

## Running the tests

```bash
dotnet test tests/OutboxDemo.Tests/OutboxDemo.Tests.csproj --verbosity normal
```

## Related Guides & Engineering Services by PKey

- [The Outbox Pattern in .NET: Never Lose or Duplicate an Event Again](https://pkey.info/knowledge-base/the-outbox-pattern-in-net-never-lose-or-duplicate-an-event-again/)
- [Idempotent Message Consumers in .NET](https://pkey.info/knowledge-base/idempotent-message-consumers-in-net-a-practical-guide-to-exactly-once-delivery-that-doesnt-exist/)
- [Distributed Tracing in .NET Microservices](https://pkey.info/knowledge-base/distributed-tracing-in-net-microservices-finding-the-request-that-broke-production/)
- [C# Backend Development Services](https://pkey.info/csharp-backend-development-services/)
- [C#/.NET Enterprise Software Development](https://pkey.info/csharp-dotnet-enterprise-software/)
- [IT Staff Augmentation & Dedicated .NET Engineers](https://pkey.info/it-staff-augmentation/)
