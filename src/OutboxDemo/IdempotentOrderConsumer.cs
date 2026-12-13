using System.Text.Json;
using Dapper;
using Microsoft.Data.Sqlite;

namespace OutboxDemo;

public sealed class IdempotentOrderConsumer
{
    private readonly string _connectionString;

    public IdempotentOrderConsumer(string connectionString)
    {
        _connectionString = connectionString;
    }

    /// <summary>
    /// Processes an OrderCreated event at most once per unique messageId.
    /// Returns true when the reservation was created, or false when the duplicate delivery was skipped.
    /// </summary>
    public async Task<bool> HandleAsync(string messageId, string payload, CancellationToken ct = default)
    {
        var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(payload)
            ?? throw new InvalidOperationException("Invalid OrderCreatedEvent payload.");

        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        try
        {
            var now = DateTime.UtcNow.ToString("O");

            var inserted = await connection.ExecuteAsync(new CommandDefinition(
                """
                INSERT INTO ProcessedMessages (MessageId, ProcessedAtUtc)
                VALUES (@MessageId, @ProcessedAtUtc)
                ON CONFLICT(MessageId) DO NOTHING;
                """,
                new { MessageId = messageId, ProcessedAtUtc = now },
                transaction: transaction,
                cancellationToken: ct));

            if (inserted == 0)
            {
                await transaction.CommitAsync(ct);
                return false;
            }

            await connection.ExecuteAsync(new CommandDefinition(
                """
                INSERT INTO InventoryReservations (ReservationId, OrderId, MessageId, CreatedAtUtc)
                VALUES (@ReservationId, @OrderId, @MessageId, @CreatedAtUtc);
                """,
                new
                {
                    ReservationId = Guid.NewGuid().ToString("D"),
                    OrderId = evt.OrderId.ToString("D"),
                    MessageId = messageId,
                    CreatedAtUtc = now
                },
                transaction: transaction,
                cancellationToken: ct));

            await transaction.CommitAsync(ct);
            return true;
        }
        catch
        {
            await transaction.RollbackAsync(ct);
            throw;
        }
    }
}
