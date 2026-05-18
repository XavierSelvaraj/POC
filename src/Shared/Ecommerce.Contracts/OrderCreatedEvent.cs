namespace Ecommerce.Contracts;

public sealed record OrderCreatedEvent(
    Guid OrderId,
    Guid ProductId,
    int Quantity);
