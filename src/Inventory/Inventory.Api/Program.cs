using Ecommerce.Resilience;
using Inventory.Application;
using Inventory.Infrastructure;
using Inventory.Infrastructure.Caching;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddInventoryInfrastructure(builder.Configuration);
builder.Services.AddEcommerceResilience();
builder.Services.AddHealthChecks()
    .AddSqlServer(builder.Configuration.GetConnectionString("InventoryDb")!)
    .AddRedis(builder.Configuration["Redis:Configuration"]!);

var app = builder.Build();

app.MapHealthChecks("/health");

app.MapGet("/api/products/{id:guid}/stock", async (Guid id, IInventoryService inventory, CancellationToken ct) =>
{
    var stock = await inventory.GetStockAsync(id, ct).ConfigureAwait(false);
    return stock is null ? Results.NotFound() : Results.Ok(stock);
});

app.MapGet("/api/stock", async (IInventoryService inventory, CancellationToken ct) =>
{
    var stock = await inventory.GetAllStockAsync(ct).ConfigureAwait(false);
    return Results.Ok(stock);
});

app.MapPut("/api/products/{id:guid}/stock", async (Guid id, UpdateStockRequest request, IInventoryService inventory, RedisStockCache cache, CancellationToken ct) =>
{
    if (request.AvailableQuantity < 0)
        return Results.BadRequest(new { error = "Available quantity cannot be negative." });

    var updated = await inventory.UpdateStockAsync(id, request.AvailableQuantity, ct).ConfigureAwait(false);
    if (!updated)
        return Results.NotFound();

    await cache.InvalidateAsync(id, ct).ConfigureAwait(false);
    await cache.InvalidateAllStocksAsync(ct).ConfigureAwait(false);
    var stock = await inventory.GetStockAsync(id, ct).ConfigureAwait(false);
    return Results.Ok(stock);
});

app.Run();
