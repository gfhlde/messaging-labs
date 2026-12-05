using Dapper;

public class DbInitializer : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public DbInitializer(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        DROP TABLE IF EXISTS outbox_messages;

        CREATE TABLE outbox_messages (
            id             uuid PRIMARY KEY,
            order_id       uuid NOT NULL,
            type           text NOT NULL,
            payload        jsonb NOT NULL,
            created_at     timestamptz NOT NULL DEFAULT now(),
            dispatched_at  timestamptz,
            attempts       integer NOT NULL DEFAULT 0,
            next_retry_at  timestamptz NOT NULL DEFAULT now(),
            failed_at      timestamptz
        );

        CREATE INDEX IF NOT EXISTS ix_outbox_pending
            ON outbox_messages (next_retry_at, created_at)
            WHERE dispatched_at IS NULL AND failed_at IS NULL;

        CREATE INDEX IF NOT EXISTS ix_outbox_order_id
            ON outbox_messages (order_id, created_at);
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await conn.ExecuteAsync(Sql);
        Console.WriteLine("[db] схема Event Sourcing готова");
    }
}
