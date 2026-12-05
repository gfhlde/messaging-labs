using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

public class RabbitConsumerService : BackgroundService
{
    private readonly IConfiguration _config;
    private readonly OrderEventHandler _handler;
    private IConnection? _connection;
    private IModel? _channel;

    public RabbitConsumerService(IConfiguration config, OrderEventHandler handler)
        => (_config, _handler) = (config, handler);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // Даём 1 секунду на инициализацию таблиц DbInitializer
        await Task.Delay(1000, ct);

        var factory = new ConnectionFactory
        {
            HostName = _config["RabbitMq:Host"] ?? "127.0.0.1",
            UserName = _config["RabbitMq:UserName"] ?? "rabbit",
            Password = _config["RabbitMq:Password"] ?? "rabbit",
            DispatchConsumersAsync = true
        };

        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        // Объявляем основную очередь и DLQ (очередь для сбойных сообщений)
        _channel.QueueDeclare(queue: "orders.events", durable: true, exclusive: false, autoDelete: false);
        _channel.QueueDeclare(queue: "orders.events.dlq", durable: true, exclusive: false, autoDelete: false);

        // Берем по 1 сообщению за раз (fair dispatch)
        _channel.BasicQos(prefetchSize: 0, prefetchCount: 1, global: false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            var type = ea.BasicProperties.Type ?? "unknown";

            try
            {
                using var doc = JsonDocument.Parse(json);
                var eventId = doc.RootElement.GetProperty("eventId").GetGuid();

                await _handler.HandleAsync(eventId, type, json, ct);

                // Подтверждаем обработку только ПОСЛЕ коммита транзакции в PostgreSQL
                _channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[consumer] ошибка обработки сообщения: {ex.Message} -> отправка в DLQ");

                // Отправляем проблемное сообщение в DLQ и удаляем из основной очереди
                var dlqProps = _channel.CreateBasicProperties();
                dlqProps.Persistent = true;
                dlqProps.Type = type;

                _channel.BasicPublish(
                    exchange: "",
                    routingKey: "orders.events.dlq",
                    basicProperties: dlqProps,
                    body: ea.Body);

                _channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            }
        };

        _channel.BasicConsume(queue: "orders.events", autoAck: false, consumer: consumer);
        Console.WriteLine("[consumer] подписка на очередь orders.events активна");

        await Task.Delay(Timeout.Infinite, ct);
    }

    public override void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
        base.Dispose();
    }
}
