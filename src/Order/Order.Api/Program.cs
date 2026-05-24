using Order.Application;
using Order.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOrderInfrastructure(builder.Configuration);
builder.Services.AddHealthChecks()
    .AddSqlServer(builder.Configuration.GetConnectionString("OrderDb")!);

var app = builder.Build();

app.MapHealthChecks("/health");

app.MapGet("/api/v1", () => {
    return Results.Ok("v1");
});

app.MapPost("/api/orders", async (CreateOrderRequest request, IOrderService orders, CancellationToken ct) =>
{
    if (request.Quantity <= 0)
        return Results.BadRequest(new { error = "Quantity must be greater than zero." });

    var result = await orders.CreateOrderAsync(request, ct).ConfigureAwait(false);
    return Results.Accepted($"/api/orders/{result.OrderId}", result);
});

app.MapGet("/api/orders/{id:guid}", async (Guid id, IOrderService orders, CancellationToken ct) =>
{
    var order = await orders.GetOrderAsync(id, ct).ConfigureAwait(false);
    return order is null ? Results.NotFound() : Results.Ok(order);
});

app.MapGet("/api/orders", async (IOrderService orders, CancellationToken ct) =>
{
    var allOrders = await orders.GetAllOrdersAsync(ct).ConfigureAwait(false);
    return Results.Ok(allOrders);
});

app.Run();
