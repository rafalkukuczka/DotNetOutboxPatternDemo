using System.Text.Json;
using Dapper;
using Microsoft.Data.Sqlite;

namespace OutboxDemo;

public sealed class OrderService
{
    private readonly string _connectionString;

    public OrderService(string connectionString)
    {
        _connectionString = connectionString;
    }

    public async Task<Guid> CreateOrderAsync(
        CreateOrderCommand command,
        bool simulateFailureBeforeCommit = false,
        CancellationToken ct = default)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        try
        {
            var orderId = Guid.NewGuid();
            var now = DateTime.UtcNow;

            await connection.ExecuteAsync(new CommandDefinition(
                """
                INSERT INTO Orders (OrderId, CustomerId, Total, CreatedAtUtc)
                VALUES (@OrderId, @CustomerId, @Total, @CreatedAtUtc);
                """,
                new
                {
                    OrderId = orderId.ToString("D"),
                    CustomerId = command.CustomerId.ToString("D"),
                    Total = (double)command.Total,
                    CreatedAtUtc = now.ToString("O")
                },
                transaction: transaction,
                cancellationToken: ct));

            if (simulateFailureBeforeCommit)
            {
                throw new InvalidOperationException("Simulated failure before outbox insert/commit.");
            }

            var payload = JsonSerializer.Serialize(new OrderCreatedEvent(orderId, command.CustomerId, command.Total, now));

            await connection.ExecuteAsync(new CommandDefinition(
                """
                INSERT INTO OutboxMessages (Id, Type, Payload, CreatedAtUtc, ProcessedAtUtc)
                VALUES (@Id, @Type, @Payload, @CreatedAtUtc, NULL);
                """,
                new
                {
                    Id = Guid.NewGuid().ToString("D"),
                    Type = "OrderCreated",
                    Payload = payload,
                    CreatedAtUtc = now.ToString("O")
                },
                transaction: transaction,
                cancellationToken: ct));

            await transaction.CommitAsync(ct);
            return orderId;
        }
        catch
        {
            await transaction.RollbackAsync(ct);
            throw;
        }
    }
}
