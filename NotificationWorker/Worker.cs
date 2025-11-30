using Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace NotificationWorker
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
            _connection = await factory.CreateConnectionAsync(stoppingToken);
            _channel = await _connection.CreateChannelAsync(cancellationToken:stoppingToken);

            // 1. Declare Main Exchange
            await _channel.ExchangeDeclareAsync(exchange: "order_exchange", type: ExchangeType.Topic);

            // 2. Define Dead Letter Exchange 
            var dlxExchangeName = "order_dlx";
            await _channel.ExchangeDeclareAsync(exchange: dlxExchangeName, type: ExchangeType.Fanout);
            var dlxQueueName = "notification_dead_letter_queue";
            await _channel.QueueDeclareAsync(queue: dlxQueueName, durable: true, exclusive: false, autoDelete: false);
            await _channel.QueueBindAsync(queue: dlxQueueName, exchange: dlxExchangeName, routingKey: "");

            var args = new Dictionary<string, object?>
            {
                {"x-dead-letter-exchange",dlxExchangeName }
            };

            //3. Define Normal Exchange
            var queueName = "notification_queue";
            await _channel.QueueDeclareAsync(queue:queueName,durable:true,exclusive:false,autoDelete:false,arguments:args);
            await _channel.QueueBindAsync(queue: queueName, exchange: "order_exchange", routingKey: "order.created.urgent");

            _logger.LogInformation("Notification Worker with DLX protection waiting for messages...");

            await base.StartAsync(stoppingToken);
            
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Use Async Consumer
            var consumer = new AsyncEventingBasicConsumer(_channel!);

            consumer.ReceivedAsync += async (model, ea) =>
            {
                try
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(message);

                    // SIMULATE POISON MESSAGE
                    if (orderEvent != null && orderEvent.Quantity < 0) {
                        _logger.LogWarning($"[!] Poison Message detected: {orderEvent.ProductName} : {orderEvent.Quantity}");

                        // Requeue: False 
                        await _channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
                        return;
                    }
                    _logger.LogInformation($"[Notification] Sending mail for Item: {orderEvent?.ProductName}");

                    // Simulate async work (DB call)
                    await Task.Delay(100, stoppingToken);

                    // Async Ack
                    await _channel!.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error processing message");
                    // Async Nack
                    await _channel!.BasicNackAsync(ea.DeliveryTag, false, true);
                }
            };

            // Async Consume
            await _channel!.BasicConsumeAsync(queue: "notification_queue", autoAck: false, consumer: consumer);

            // Keep the service alive
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }

        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_channel != null) await _channel.CloseAsync();
            if (_connection != null) await _connection.CloseAsync();
            await base.StopAsync(cancellationToken);
        }
    }
}
