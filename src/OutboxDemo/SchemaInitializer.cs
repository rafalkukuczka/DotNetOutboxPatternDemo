using Dapper;
using Microsoft.Data.Sqlite;

namespace OutboxDemo;

public static class SchemaInitializer
{
    public static async Task InitializeAsync(string connectionString, CancellationToken ct = default)
    {
        await using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync(ct);

        const string sql = """
            CREATE TABLE IF NOT EXISTS Orders (
                OrderId TEXT PRIMARY KEY,
                CustomerId TEXT NOT NULL,
                Total REAL NOT NULL,
                CreatedAtUtc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS OutboxMessages (
                Id TEXT PRIMARY KEY,
                Type TEXT NOT NULL,
                Payload TEXT NOT NULL,
                CreatedAtUtc TEXT NOT NULL,
                ProcessedAtUtc TEXT NULL
            );

            CREATE INDEX IF NOT EXISTS IX_OutboxMessages_Unprocessed
                ON OutboxMessages (CreatedAtUtc)
                WHERE ProcessedAtUtc IS NULL;

            CREATE TABLE IF NOT EXISTS ProcessedMessages (
                MessageId TEXT PRIMARY KEY,
                ProcessedAtUtc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS InventoryReservations (
                ReservationId TEXT PRIMARY KEY,
                OrderId TEXT NOT NULL,
                MessageId TEXT NOT NULL,
                CreatedAtUtc TEXT NOT NULL
            );
            """;

        await connection.ExecuteAsync(new CommandDefinition(sql, cancellationToken: ct));
    }
}
