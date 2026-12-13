using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Hosting;

namespace OutboxDemo;

public sealed class OutboxRelay : BackgroundService
{
    private readonly string _connectionString;
    private readonly IBrokerPublisher _publisher;
    private readonly TimeSpan _pollInterval;
    private readonly int _batchSize;

    public OutboxRelay(
        string connectionString,
        IBrokerPublisher publisher,
        TimeSpan? pollInterval = null,
        int batchSize = 100)
    {
        _connectionString = connectionString;
        _publisher = publisher;
        _pollInterval = pollInterval ?? TimeSpan.FromSeconds(1);
        _batchSize = batchSize;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await RelayBatchAsync(stoppingToken);
            await Task.Delay(_pollInterval, stoppingToken);
        }
    }

    public async Task<int> RelayBatchAsync(CancellationToken ct = default)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);

        var messages = (await connection.QueryAsync<OutboxMessage>(new CommandDefinition(
            """
            SELECT Id, Type, Payload, CreatedAtUtc, ProcessedAtUtc
            FROM OutboxMessages
            WHERE ProcessedAtUtc IS NULL
            ORDER BY CreatedAtUtc
            LIMIT @BatchSize;
            """,
            new { BatchSize = _batchSize },
            cancellationToken: ct))).ToList();

        var relayed = 0;
        foreach (var message in messages)
        {
            await _publisher.PublishAsync(message.Id, message.Type, message.Payload, ct);

            await connection.ExecuteAsync(new CommandDefinition(
                """
                UPDATE OutboxMessages
                SET ProcessedAtUtc = @ProcessedAtUtc
                WHERE Id = @Id;
                """,
                new
                {
                    Id = message.Id,
                    ProcessedAtUtc = DateTime.UtcNow.ToString("O")
                },
                cancellationToken: ct));

            relayed++;
        }

        return relayed;
    }

    public async Task<int> PurgeProcessedBeforeAsync(DateTime cutoffUtc, CancellationToken ct = default)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);

        return await connection.ExecuteAsync(new CommandDefinition(
            """
            DELETE FROM OutboxMessages
            WHERE ProcessedAtUtc IS NOT NULL
              AND ProcessedAtUtc < @CutoffUtc;
            """,
            new { CutoffUtc = cutoffUtc.ToString("O") },
            cancellationToken: ct));
    }
}
