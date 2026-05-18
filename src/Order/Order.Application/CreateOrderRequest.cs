namespace Order.Application;

public sealed record CreateOrderRequest(Guid ProductId, int Quantity);

public sealed record CreateOrderResult(Guid OrderId, string Status);

public sealed record OrderDto(Guid Id, Guid ProductId, int Quantity, string Status, DateTimeOffset CreatedAt);
