using Contracts;
using RabbitMQ.Client;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<IConnection>(sp =>
{
    var factory = new ConnectionFactory { HostName="localhost" };
    return factory.CreateConnectionAsync().Result;
});

var app = builder.Build();

// Configure the HTTP request pipeline.

app.UseHttpsRedirection();

app.MapPost("/orders", async (IConnection conn, OrderRequest request) =>
{
    var orderEvent = new OrderCreatedEvent(Guid.NewGuid(), request.ProductName, request.Quantity, DateTime.UtcNow);

    // Create RabbitMQ Channels
    using var channel = await conn.CreateChannelAsync();

    // Async exchange declaration with fanout setting, doesn't support filtering
    //await channel.ExchangeDeclareAsync(exchange: "order_exchange", type: ExchangeType.Fanout);

    await channel.ExchangeDeclareAsync(exchange: "order_exchange", type: ExchangeType.Topic);

    var json = JsonSerializer.Serialize(orderEvent);
    var body = Encoding.UTF8.GetBytes(json);

    // decideing routing key, randomly mark 50% as urgent
    var isUrgent = Random.Shared.Next(2) == 0;
    var routingKey = isUrgent ? "order.created.urgent" : "order.created.normal";

    var props = new BasicProperties();
    await channel.BasicPublishAsync(
        exchange: "order_exchange",
        routingKey: routingKey,
        mandatory: false,
        basicProperties: props,
        body: body
        );
    return Results.Ok(new { Message = $"Order Sent as {routingKey}", orderEvent.OrderId });
});

app.Run();

public record OrderRequest(string ProductName, int Quantity);
