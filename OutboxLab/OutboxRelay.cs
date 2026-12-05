using Dapper;
using Npgsql;

public class OutboxRelay : BackgroundService
{
    private readonly DbConnectionFactory _factory;
    private readonly RabbitPublisher _publisher;
    private const int MaxAttempts = 5;

    public OutboxRelay(DbConnectionFactory factory, RabbitPublisher publisher)
        => (_factory, _publisher) = (factory, publisher);

    private const string TakeBatchSql = """
        SELECT id, type, payload::text AS payload, attempts
        FROM outbox_messages
        WHERE dispatched_at IS NULL
          AND failed_at IS NULL
          AND next_retry_at <= now()
        ORDER BY created_at
        LIMIT 50
        FOR UPDATE SKIP LOCKED;
        """;

    private const string MarkSentSql = """
        UPDATE outbox_messages
        SET dispatched_at = now()
        WHERE id = @Id;
        """;

    private const string MarkRetrySql = """
        UPDATE outbox_messages
        SET attempts = attempts + 1,
            next_retry_at = now() + (power(2, attempts + 1) * interval '1 second'),
            failed_at = CASE WHEN attempts + 1 >= @MaxAttempts THEN now() ELSE NULL END
        WHERE id = @Id;
        """;

    private const string CleanupSql = """
        DELETE FROM outbox_messages
        WHERE dispatched_at < now() - interval '1 day';
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var tick = 0;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await DispatchBatchAsync(ct);

                // Раз в минуту запускаем очистку старых отправленных записей (> 24 часов)
                if (++tick % 60 == 0)
                {
                    await using var conn = _factory.Create();
                    var deleted = await conn.ExecuteAsync(CleanupSql);
                    if (deleted > 0)
                        Console.WriteLine($"[cleanup] удалено устаревших записей: {deleted}");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[relay] ошибка цикла: {ex.Message}");
            }

            await Task.Delay(1000, ct);
        }
    }

    private async Task DispatchBatchAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var batch = (await conn.QueryAsync<OutboxRow>(
            new CommandDefinition(TakeBatchSql, transaction: tx, cancellationToken: ct)))
            .ToList();

        foreach (var row in batch)
        {
            try
            {
                _publisher.Publish(row.Type, row.Payload);

                await conn.ExecuteAsync(new CommandDefinition(
                    MarkSentSql, new { row.Id }, transaction: tx, cancellationToken: ct));

                Console.WriteLine($"[relay] published {row.Id} ({row.Type})");
            }
            catch (Exception ex)
            {
                await conn.ExecuteAsync(new CommandDefinition(
                    MarkRetrySql, new { row.Id, MaxAttempts }, transaction: tx, cancellationToken: ct));

                Console.WriteLine($"[relay] ошибка отправки {row.Id} (попытка {row.Attempts + 1}/{MaxAttempts}): {ex.Message}");
            }
        }

        await tx.CommitAsync(ct);
    }

    private class OutboxRow
    {
        public Guid Id { get; set; }
        public string Type { get; set; } = null!;
        public string Payload { get; set; } = null!;
        public int Attempts { get; set; }
    }
}
