using System.Text.Json;
using Dapper;
using Npgsql;

public class OrderEventHandler
{
    private readonly DbConnectionFactory _factory;

    public OrderEventHandler(DbConnectionFactory factory) => _factory = factory;

    private const string InsertInboxSql = """
        INSERT INTO inbox_messages (message_id, type, payload)
        VALUES (@MessageId, @Type, @Payload::jsonb)
        ON CONFLICT (message_id) DO NOTHING;
        """;

    private const string MarkProcessedSql = """
        UPDATE inbox_messages
        SET processed_at = now()
        WHERE message_id = @MessageId;
        """;

    private const string UpsertBonusCreatedSql = """
        INSERT INTO customer_bonuses (order_id, customer, bonus_points, status)
        VALUES (@OrderId, @Customer, @Bonus, 'pending')
        ON CONFLICT (order_id) DO NOTHING;
        """;

    private const string ConfirmBonusPaidSql = """
        UPDATE customer_bonuses
        SET status = 'accrued', updated_at = now()
        WHERE order_id = @OrderId;
        """;

    public async Task<bool> HandleAsync(Guid messageId, string type, string json, CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1. Атомарная дедупликация по message_id (eventId)
        var inserted = await conn.ExecuteAsync(new CommandDefinition(
            InsertInboxSql,
            new { MessageId = messageId, Type = type, Payload = json },
            transaction: tx,
            cancellationToken: ct));

        if (inserted == 0)
        {
            await tx.CommitAsync(ct);
            Console.WriteLine($"[inbox] ДУБЛИКАТ пропущен: {messageId} ({type})");
            return false;
        }

        // 2. Бизнес-логика в той же транзакции
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var orderId = root.GetProperty("orderId").GetGuid();

        if (type == "order.created")
        {
            var customer = root.GetProperty("customer").GetString() ?? "Unknown";
            var amount = root.GetProperty("amount").GetDecimal();
            var bonus = Math.Round(amount * 0.05m, 2);

            await conn.ExecuteAsync(new CommandDefinition(
                UpsertBonusCreatedSql,
                new { OrderId = orderId, Customer = customer, Bonus = bonus },
                transaction: tx,
                cancellationToken: ct));

            Console.WriteLine($"[inbox] обработан {messageId} (order.created): зарезервировано {bonus} бонусов для {customer}");
        }
        else if (type == "order.paid")
        {
            await conn.ExecuteAsync(new CommandDefinition(
                ConfirmBonusPaidSql,
                new { OrderId = orderId },
                transaction: tx,
                cancellationToken: ct));

            Console.WriteLine($"[inbox] обработан {messageId} (order.paid): бонусы по заказу {orderId} подтверждены (accrued)");
        }

        // 3. Отмечаем сообщение как обработанное
        await conn.ExecuteAsync(new CommandDefinition(
            MarkProcessedSql,
            new { MessageId = messageId },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
        return true;
    }
}
