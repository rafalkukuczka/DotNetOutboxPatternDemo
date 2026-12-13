namespace OutboxDemo;

public interface IBrokerPublisher
{
    Task PublishAsync(string messageId, string type, string payload, CancellationToken ct = default);
}

public sealed record PublishedEnvelope(string MessageId, string Type, string Payload);

public sealed class InMemoryBroker : IBrokerPublisher
{
    private readonly List<PublishedEnvelope> _published = new();
    private readonly object _gate = new();

    public Action? OnAfterPublish { get; set; }

    public IReadOnlyList<PublishedEnvelope> Published
    {
        get
        {
            lock (_gate)
            {
                return _published.ToList();
            }
        }
    }

    public Task PublishAsync(string messageId, string type, string payload, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _published.Add(new PublishedEnvelope(messageId, type, payload));
        }

        OnAfterPublish?.Invoke();
        return Task.CompletedTask;
    }
}
