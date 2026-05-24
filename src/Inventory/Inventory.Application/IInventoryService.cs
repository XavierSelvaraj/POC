namespace Inventory.Application;

public interface IInventoryService
{
    Task<StockDto?> GetStockAsync(Guid productId, CancellationToken cancellationToken = default);
    Task<bool> UpdateStockAsync(Guid productId, int availableQuantity, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<StockDto>> GetAllStockAsync(CancellationToken cancellationToken = default);
}
