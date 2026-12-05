using Dapper;

public class DbInitializer : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public DbInitializer(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        CREATE TABLE IF NOT EXISTS inbox_messages (
            message_id    uuid PRIMARY KEY,
            type          text NOT NULL,
            payload       jsonb NOT NULL,
            received_at   timestamptz NOT NULL DEFAULT now(),
            processed_at  timestamptz,
            attempts      integer NOT NULL DEFAULT 0,
            failed_at     timestamptz
        );

        CREATE TABLE IF NOT EXISTS customer_bonuses (
            order_id      uuid PRIMARY KEY,
            customer      text NOT NULL,
            bonus_points  numeric(10,2) NOT NULL,
            status        text NOT NULL,
            updated_at    timestamptz NOT NULL DEFAULT now()
        );
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await conn.ExecuteAsync(Sql);
        Console.WriteLine("[inbox-db] схема готова (inbox_messages + customer_bonuses)");
    }
}
