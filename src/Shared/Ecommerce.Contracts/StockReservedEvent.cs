namespace Ecommerce.Contracts;

public sealed record StockReservedEvent(
    Guid OrderId,
    Guid ProductId,
    int Quantity);
