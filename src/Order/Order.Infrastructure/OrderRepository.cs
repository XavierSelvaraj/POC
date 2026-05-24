using Dapper;
using Ecommerce.Contracts;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Order.Application;
using Order.Infrastructure.Models;

namespace Order.Infrastructure;

public sealed class OrderRepository : IOrderService
{
    private readonly string _connectionString;

    public OrderRepository(IOptions<OrderDbOptions> options)
    {
        _connectionString = options.Value.OrderDb
            ?? throw new InvalidOperationException("Connection string 'OrderDb' is not configured.");
    }

    public async Task<CreateOrderResult> CreateOrderAsync(CreateOrderRequest request, CancellationToken cancellationToken = default)
    {
        var orderId = Guid.NewGuid();
        var eventId = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;
        var payload = IntegrationEventJson.Serialize(new OrderCreatedEvent(orderId, request.ProductId, request.Quantity));

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await connection.ExecuteAsync(
                """
                INSERT INTO Orders (Id, ProductId, Quantity, Status, CreatedAt)
                VALUES (@Id, @ProductId, @Quantity, @Status, @CreatedAt);
                """,
                new
                {
                    Id = orderId,
                    request.ProductId,
                    request.Quantity,
                    Status = OrderStatus.Pending,
                    CreatedAt = now
                },
                transaction).ConfigureAwait(false);

            await connection.ExecuteAsync(
                """
                INSERT INTO OutboxMessages (Id, EventId, EventType, Payload, OccurredAt, Status, RetryCount)
                VALUES (@Id, @EventId, @EventType, @Payload, @OccurredAt, @Status, 0);
                """,
                new
                {
                    Id = Guid.NewGuid(),
                    EventId = eventId,
                    EventType = EventTypes.OrderCreated,
                    Payload = payload,
                    OccurredAt = now,
                    Status = OutboxStatus.Pending
                },
                transaction).ConfigureAwait(false);

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return new CreateOrderResult(orderId, OrderStatus.Pending);
        }
        catch
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    public async Task<OrderDto?> GetOrderAsync(Guid orderId, CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        return await connection.QuerySingleOrDefaultAsync<OrderDto>(
            """
            SELECT Id, ProductId, Quantity, Status, CreatedAt
            FROM Orders
            WHERE Id = @orderId;
            """,
            new { orderId }).ConfigureAwait(false);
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

    public async Task<bool> TryProcessInboundEventAsync(
        Guid eventId,
        string eventType,
        Guid orderId,
        string newStatus,
        CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            var exists = await connection.ExecuteScalarAsync<int>(
                "SELECT COUNT(1) FROM ProcessedEvents WHERE EventId = @eventId;",
                new { eventId },
                transaction).ConfigureAwait(false);

            if (exists > 0)
            {
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }

            await connection.ExecuteAsync(
                """
                INSERT INTO ProcessedEvents (EventId, EventType, ProcessedAt)
                VALUES (@eventId, @eventType, SYSUTCDATETIME());

                UPDATE Orders SET Status = @newStatus WHERE Id = @orderId;
                """,
                new { eventId, eventType, newStatus, orderId },
                transaction).ConfigureAwait(false);

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    public async Task<IReadOnlyList<OrderDto>> GetAllOrdersAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        var orders = await connection.QueryAsync<OrderDto>(
            """
            SELECT Id, ProductId, Quantity, Status, CreatedAt
            FROM Orders
            ORDER BY CreatedAt DESC;
            """).ConfigureAwait(false);
        return orders.AsList();
    }
}
