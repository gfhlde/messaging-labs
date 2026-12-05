public class OrderGeneratorService : BackgroundService
{
    private readonly OrderWriter _writer;
    private readonly string[] _customers = ["Ivanov", "Petrova", "Smirnov", "Kuznetsova"];

    public OrderGeneratorService(OrderWriter writer) => _writer = writer;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(10));
        while (await timer.WaitForNextTickAsync(ct))
        {
            var customer = _customers[Random.Shared.Next(_customers.Length)];
            var amount = Random.Shared.Next(100, 10_000);

            var orderId = await _writer.CreateOrderAsync(customer, amount, ct);
            Console.WriteLine($"[es] 1. Создан заказ {orderId} для {customer} ({amount} RUB)");

            await Task.Delay(2000, ct);

            await _writer.PayOrderAsync(orderId, amount, ct);
            Console.WriteLine($"[es] 2. Оплачен заказ {orderId}");

            var aggregate = await _writer.LoadOrderAsync(orderId, ct);
            Console.WriteLine($"[es] 3. Сборка из потока событий -> Заказ {aggregate.Id}: клиент={aggregate.Customer}, сумма={aggregate.Amount}, статус={aggregate.Status}, версия={aggregate.Version}");
        }
    }
}
