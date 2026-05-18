namespace Inventory.Application;

public sealed record StockDto(Guid ProductId, string Sku, int AvailableQuantity);

public sealed record UpdateStockRequest(int AvailableQuantity);
