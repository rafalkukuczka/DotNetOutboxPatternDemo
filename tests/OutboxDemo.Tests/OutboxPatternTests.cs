using Dapper;
using Microsoft.Data.Sqlite;
using OutboxDemo;
using Xunit;

namespace OutboxDemo.Tests;

public sealed class OutboxPatternTests : IAsyncLifetime
{
    private readonly string _dbPath;
    private readonly string _connectionString;

    public OutboxPatternTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"outbox-demo-{Guid.NewGuid():N}.db");
        _connectionString = $"Data Source={_dbPath};Pooling=False";
    }

    public Task InitializeAsync() => SchemaInitializer.InitializeAsync(_connectionString);

    public Task DisposeAsync()
    {
        SqliteConnection.ClearAllPools();
        if (File.Exists(_dbPath))
        {
            File.Delete(_dbPath);
        }
        return Task.CompletedTask;
    }

    [Fact]
    public async Task CreateOrder_RollsBackBothOrderAndOutbox_WhenFailureOccursBeforeCommit()
    {
        var service = new OrderService(_connectionString);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            service.CreateOrderAsync(new CreateOrderCommand(Guid.NewGuid(), 199.95m), simulateFailureBeforeCommit: true));

        await using var connection = new SqliteConnection(_connectionString);
        var orderCount = await connection.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM Orders;");
        var outboxCount = await connection.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM OutboxMessages;");

        Assert.Equal(0, orderCount);
        Assert.Equal(0, outboxCount);
    }

    [Fact]
    public async Task Relay_PublishesOutboxMessage_AndMarksProcessed()
    {
        var service = new OrderService(_connectionString);
        var broker = new InMemoryBroker();
        var relay = new OutboxRelay(_connectionString, broker);
        var consumer = new IdempotentOrderConsumer(_connectionString);

        var orderId = await service.CreateOrderAsync(new CreateOrderCommand(Guid.NewGuid(), 420.00m));
        var relayed = await relay.RelayBatchAsync();

        Assert.Equal(1, relayed);
        Assert.Single(broker.Published);

        var envelope = broker.Published[0];
        var applied = await consumer.HandleAsync(envelope.MessageId, envelope.Payload);
        Assert.True(applied);

        await using var connection = new SqliteConnection(_connectionString);
        var unprocessed = await connection.ExecuteScalarAsync<int>(
            "SELECT COUNT(*) FROM OutboxMessages WHERE ProcessedAtUtc IS NULL;");
        var reservationCount = await connection.ExecuteScalarAsync<int>(
            "SELECT COUNT(*) FROM InventoryReservations WHERE OrderId = @OrderId;",
            new { OrderId = orderId.ToString("D") });

        Assert.Equal(0, unprocessed);
        Assert.Equal(1, reservationCount);
    }

    [Fact]
    public async Task CrashAfterPublishBeforeAck_CausesRedelivery_DeduplicatedByIdempotentConsumer()
    {
        var service = new OrderService(_connectionString);
        var broker = new InMemoryBroker();
        var relay = new OutboxRelay(_connectionString, broker);
        var consumer = new IdempotentOrderConsumer(_connectionString);

        var orderId = await service.CreateOrderAsync(new CreateOrderCommand(Guid.NewGuid(), 999.50m));

        // Simulate a process crash right after publishing to the broker, before updating ProcessedAtUtc.
        var crashedOnce = false;
        broker.OnAfterPublish = () =>
        {
            if (!crashedOnce)
            {
                crashedOnce = true;
                throw new TimeoutException("Simulated crash before updating ProcessedAtUtc.");
            }
        };

        await Assert.ThrowsAsync<TimeoutException>(() => relay.RelayBatchAsync());

        // Second pass succeeds and publishes the same OutboxMessage.Id again (at-least-once delivery).
        var relayedOnRetry = await relay.RelayBatchAsync();
        Assert.Equal(1, relayedOnRetry);
        Assert.Equal(2, broker.Published.Count);
        Assert.Equal(broker.Published[0].MessageId, broker.Published[1].MessageId);

        var firstDeliveryApplied = await consumer.HandleAsync(broker.Published[0].MessageId, broker.Published[0].Payload);
        var duplicateDeliveryApplied = await consumer.HandleAsync(broker.Published[1].MessageId, broker.Published[1].Payload);

        Assert.True(firstDeliveryApplied);
        Assert.False(duplicateDeliveryApplied);

        await using var connection = new SqliteConnection(_connectionString);
        var reservationCount = await connection.ExecuteScalarAsync<int>(
            "SELECT COUNT(*) FROM InventoryReservations WHERE OrderId = @OrderId;",
            new { OrderId = orderId.ToString("D") });

        Assert.Equal(1, reservationCount);
    }

    [Fact]
    public async Task PurgeProcessedBeforeAsync_RemovesOldProcessedRows()
    {
        var service = new OrderService(_connectionString);
        var broker = new InMemoryBroker();
        var relay = new OutboxRelay(_connectionString, broker);

        await service.CreateOrderAsync(new CreateOrderCommand(Guid.NewGuid(), 50.00m));
        await relay.RelayBatchAsync();

        var purged = await relay.PurgeProcessedBeforeAsync(DateTime.UtcNow.AddMinutes(1));
        Assert.Equal(1, purged);

        await using var connection = new SqliteConnection(_connectionString);
        var remaining = await connection.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM OutboxMessages;");
        Assert.Equal(0, remaining);
    }
}
