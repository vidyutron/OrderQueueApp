using Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Data.Common;
using System.Text;
using System.Text.Json;
using System.Threading;

namespace InventoryWorker
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private IConnection? _connection;
        private IChannel? _channel;

        public Worker(ILogger<Worker> logger)
        {
            _logger = logger;
        }

        public override async Task StartAsync(CancellationToken stoppingToken)
        {
            var factory = new ConnectionFactory { HostName = "localhost" };

            // Async Connection & Channel
            _connection = await factory.CreateConnectionAsync(stoppingToken);
            _channel = await _connection.CreateChannelAsync(cancellationToken:stoppingToken);

            await _channel.ExchangeDeclareAsync(exchange: "order_exchange", type:ExchangeType.Topic);

            var queueName = "inventory_queue";
            await _channel.QueueDeclareAsync(queue: queueName, durable: true, exclusive: false, autoDelete: false);
            await _channel.QueueBindAsync(queue: queueName, exchange: "order_exchange", routingKey: "order.created.#");

            _logger.LogInformation("Inventory Worker Waiting for messages...");

            await base.StartAsync(stoppingToken);
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = new AsyncEventingBasicConsumer(_channel);

            consumer.ReceivedAsync += async (model, ea) =>
            {
                try
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(message);

                    _logger.LogInformation($"[Inventory] Reducing Stock for Item: {orderEvent?.ProductName}");

                    await Task.Delay(100,stoppingToken);

                    await _channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error Processing Message");
                    await _channel!.BasicNackAsync(ea.DeliveryTag, false, true);
                }
            };

            await _channel!.BasicConsumeAsync(queue: "inventory_queue", autoAck: false, consumer: consumer);

            await Task.Delay(Timeout.Infinite,stoppingToken);
        }
    }
}
