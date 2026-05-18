namespace Ecommerce.Contracts;

public sealed record StockReservationFailedEvent(
    Guid OrderId,
    Guid ProductId,
    int Quantity,
    string Reason);
