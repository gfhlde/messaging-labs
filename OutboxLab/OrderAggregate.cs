using System.Text.Json;

public class OrderAggregate
{
    public Guid Id { get; private set; }
    public string Customer { get; private set; } = "";
    public decimal Amount { get; private set; }
    public string Status { get; private set; } = "new";
    public int Version { get; private set; }

    public static OrderAggregate Rehydrate(IEnumerable<(string Type, string Payload)> events)
    {
        var agg = new OrderAggregate();
        foreach (var (type, payload) in events)
        {
            agg.Apply(type, payload);
        }
        return agg;
    }

    private void Apply(string type, string payload)
    {
        using var doc = JsonDocument.Parse(payload);
        var root = doc.RootElement;

        switch (type)
        {
            case "order.created":
                Id = root.GetProperty("orderId").GetGuid();
                Customer = root.GetProperty("customer").GetString() ?? "";
                Amount = root.GetProperty("amount").GetDecimal();
                Status = "created";
                Version++;
                break;

            case "order.paid":
                Status = "paid";
                Version++;
                break;
        }
    }
}
