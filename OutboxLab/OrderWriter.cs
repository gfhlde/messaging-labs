using Dapper;

public class OrderWriter
{
    private readonly DbConnectionFactory _factory;

    public OrderWriter(DbConnectionFactory factory) => _factory = factory;

    private const string AppendEventSql = """
        INSERT INTO outbox_messages (id, order_id, type, payload)
        VALUES (@EventId, @OrderId, @Type, @Payload::jsonb);
        """;

    private const string LoadStreamSql = """
        SELECT type, payload::text AS payload
        FROM outbox_messages
        WHERE order_id = @OrderId
        ORDER BY created_at;
        """;

    public async Task<Guid> CreateOrderAsync(string customer, decimal amount, CancellationToken ct = default)
    {
        var orderId = Guid.NewGuid();
        var eventId = Guid.NewGuid();

        var payload = $$"""
            {
                "eventId": "{{eventId}}",
                "orderId": "{{orderId}}",
                "customer": "{{customer}}",
                "amount": {{amount.ToString(System.Globalization.CultureInfo.InvariantCulture)}},
                "createdAt": "{{DateTimeOffset.UtcNow:O}}"
            }
            """;

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition(
            AppendEventSql,
            new { EventId = eventId, OrderId = orderId, Type = "order.created", Payload = payload },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
        return orderId;
    }

    public async Task PayOrderAsync(Guid orderId, decimal paidAmount, CancellationToken ct = default)
    {
        var eventId = Guid.NewGuid();

        var payload = $$"""
            {
                "eventId": "{{eventId}}",
                "orderId": "{{orderId}}",
                "paidAmount": {{paidAmount.ToString(System.Globalization.CultureInfo.InvariantCulture)}},
                "paidAt": "{{DateTimeOffset.UtcNow:O}}"
            }
            """;

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition(
            AppendEventSql,
            new { EventId = eventId, OrderId = orderId, Type = "order.paid", Payload = payload },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
    }

    public async Task<OrderAggregate> LoadOrderAsync(Guid orderId, CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        var rows = await conn.QueryAsync<(string Type, string Payload)>(
            new CommandDefinition(LoadStreamSql, new { OrderId = orderId }, cancellationToken: ct));

        return OrderAggregate.Rehydrate(rows);
    }
}
