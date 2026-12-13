namespace OutboxDemo;

public sealed record CreateOrderCommand(Guid CustomerId, decimal Total);

public sealed record OrderCreatedEvent(Guid OrderId, Guid CustomerId, decimal Total, DateTime CreatedAtUtc);

public sealed class OutboxMessage
{
    public string Id { get; init; } = string.Empty;
    public string Type { get; init; } = string.Empty;
    public string Payload { get; init; } = string.Empty;
    public string CreatedAtUtc { get; init; } = string.Empty;
    public string? ProcessedAtUtc { get; init; }
}
