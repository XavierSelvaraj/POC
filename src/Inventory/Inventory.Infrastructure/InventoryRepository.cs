using Dapper;
using Ecommerce.Contracts;
using Inventory.Application;
using Inventory.Infrastructure.Models;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace Inventory.Infrastructure;

public sealed class InventoryRepository : IInventoryService
{
    private readonly string _connectionString;

    public InventoryRepository(IOptions<InventoryDbOptions> options)
    {
        _connectionString = options.Value.InventoryDb
            ?? throw new InvalidOperationException("Connection string 'InventoryDb' is not configured.");
    }

    public async Task<StockDto?> GetStockAsync(Guid productId, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        return await connection.QuerySingleOrDefaultAsync<StockDto>(
            """
            SELECT ProductId, Sku, AvailableQuantity
            FROM Products
            WHERE ProductId = @productId;
            """,
            new { productId }).ConfigureAwait(false);
    }

    public async Task<bool> UpdateStockAsync(Guid productId, int availableQuantity, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        var updated = await connection.ExecuteAsync(
            """
            UPDATE Products
            SET AvailableQuantity = @availableQuantity
            WHERE ProductId = @productId;
            """,
            new { productId, availableQuantity }).ConfigureAwait(false);
        return updated > 0;
    }

    public async Task<bool> ProcessOrderCreatedAsync(OrderCreatedEvent orderCreated, Guid eventId, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            var alreadyProcessed = await connection.ExecuteScalarAsync<int>(
                "SELECT COUNT(1) FROM ProcessedEvents WHERE EventId = @eventId;",
                new { eventId },
                transaction).ConfigureAwait(false);

            if (alreadyProcessed > 0)
            {
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }

            var available = await connection.ExecuteScalarAsync<int?>(
                """
                SELECT AvailableQuantity FROM Products WITH (UPDLOCK, ROWLOCK)
                WHERE ProductId = @ProductId;
                """,
                new { orderCreated.ProductId },
                transaction).ConfigureAwait(false);

            if (available is null)
            {
                await EnqueueOutboxInTransactionAsync(
                    connection,
                    transaction,
                    IntegrationEventJson.Create(
                        EventTypes.StockReservationFailed,
                        new StockReservationFailedEvent(
                            orderCreated.OrderId,
                            orderCreated.ProductId,
                            orderCreated.Quantity,
                            "Product not found")),
                    cancellationToken).ConfigureAwait(false);

                await MarkProcessedInTransactionAsync(connection, transaction, eventId, EventTypes.OrderCreated, cancellationToken)
                    .ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }

            if (available.Value < orderCreated.Quantity)
            {
                await EnqueueOutboxInTransactionAsync(
                    connection,
                    transaction,
                    IntegrationEventJson.Create(
                        EventTypes.StockReservationFailed,
                        new StockReservationFailedEvent(
                            orderCreated.OrderId,
                            orderCreated.ProductId,
                            orderCreated.Quantity,
                            "Insufficient stock")),
                    cancellationToken).ConfigureAwait(false);

                await MarkProcessedInTransactionAsync(connection, transaction, eventId, EventTypes.OrderCreated, cancellationToken)
                    .ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }

            await connection.ExecuteAsync(
                """
                UPDATE Products
                SET AvailableQuantity = AvailableQuantity - @Quantity
                WHERE ProductId = @ProductId;

                INSERT INTO StockReservations (OrderId, ProductId, Quantity, ReservedAt)
                VALUES (@OrderId, @ProductId, @Quantity, SYSUTCDATETIME());
                """,
                orderCreated,
                transaction).ConfigureAwait(false);

            await EnqueueOutboxInTransactionAsync(
                connection,
                transaction,
                IntegrationEventJson.Create(
                    EventTypes.StockReserved,
                    new StockReservedEvent(orderCreated.OrderId, orderCreated.ProductId, orderCreated.Quantity)),
                cancellationToken).ConfigureAwait(false);

            await MarkProcessedInTransactionAsync(connection, transaction, eventId, EventTypes.OrderCreated, cancellationToken)
                .ConfigureAwait(false);

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    public async Task<IReadOnlyList<OutboxMessageRow>> GetPendingOutboxBatchAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        var rows = await connection.QueryAsync<OutboxMessageRow>(
            """
            SELECT TOP (@batchSize) Id, EventId, EventType, Payload, OccurredAt, Status, RetryCount
            FROM OutboxMessages WITH (UPDLOCK, ROWLOCK, READPAST)
            WHERE Status = @pending AND OccurredAt <= SYSUTCDATETIME()
            ORDER BY OccurredAt;
            """,
            new { batchSize, pending = OutboxStatus.Pending }).ConfigureAwait(false);
        return rows.AsList();
    }

    public async Task MarkOutboxSentAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        var updated = await connection.ExecuteAsync(
            """
            UPDATE OutboxMessages
            SET Status = @sent, SentAt = SYSUTCDATETIME()
            WHERE Id = @id AND Status = @pending;
            """,
            new { id, sent = OutboxStatus.Sent, pending = OutboxStatus.Pending }).ConfigureAwait(false);

        if (updated == 0)
            throw new InvalidOperationException($"Outbox message {id} was not in Pending state.");
    }

    public async Task IncrementOutboxRetryAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.ExecuteAsync(
            """
            UPDATE OutboxMessages
            SET RetryCount = RetryCount + 1
            WHERE Id = @id AND Status = @pending;
            """,
            new { id, pending = OutboxStatus.Pending }).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<StockDto>> GetAllStockAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        var stock = await connection.QueryAsync<StockDto>(
            """
            SELECT ProductId, Sku, AvailableQuantity
            FROM Products
            ORDER BY ProductId;
            """).ConfigureAwait(false);
        return stock.AsList();
    }

    private static async Task EnqueueOutboxInTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        IntegrationEvent integrationEvent,
        CancellationToken cancellationToken)
    {
        await connection.ExecuteAsync(
            """
            INSERT INTO OutboxMessages (Id, EventId, EventType, Payload, OccurredAt, Status, RetryCount)
            VALUES (@Id, @EventId, @EventType, @Payload, @OccurredAt, @Status, 0);
            """,
            new
            {
                Id = Guid.NewGuid(),
                integrationEvent.EventId,
                integrationEvent.EventType,
                Payload = integrationEvent.PayloadJson,
                integrationEvent.OccurredAt,
                Status = OutboxStatus.Pending
            },
            transaction).ConfigureAwait(false);
    }

    private static async Task MarkProcessedInTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        Guid eventId,
        string eventType,
        CancellationToken cancellationToken)
    {
        await connection.ExecuteAsync(
            """
            INSERT INTO ProcessedEvents (EventId, EventType, ProcessedAt)
            VALUES (@eventId, @eventType, SYSUTCDATETIME());
            """,
            new { eventId, eventType },
            transaction).ConfigureAwait(false);
    }
}
