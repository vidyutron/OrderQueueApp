namespace Contracts
{
    public record OrderCreatedEvent(Guid OrderId, string ProductName, int Quantity, DateTime CreatedAt);
}
