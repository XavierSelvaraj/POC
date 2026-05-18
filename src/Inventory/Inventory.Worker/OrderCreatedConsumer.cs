using Confluent.Kafka;
using Ecommerce.Contracts;
using Ecommerce.Messaging;
using Inventory.Infrastructure;
using Inventory.Infrastructure.Caching;
using Microsoft.Extensions.Options;

namespace Inventory.Worker;

public sealed class OrderCreatedConsumer : KafkaConsumerRunner
{
    private readonly InventoryRepository _repository;
    private readonly RedisStockCache _cache;
    private readonly KafkaOptions _kafkaOptions;

    public OrderCreatedConsumer(
        IOptions<KafkaOptions> options,
        IIntegrationEventPublisher publisher,
        InventoryRepository repository,
        RedisStockCache cache,
        ILogger<OrderCreatedConsumer> logger)
        : base(options, logger, publisher)
    {
        _repository = repository;
        _cache = cache;
        _kafkaOptions = options.Value;
    }

    protected override string Topic => _kafkaOptions.OrderEventsTopic;
    protected override string ConsumerGroup => _kafkaOptions.InventoryConsumerGroup;
    protected override string DlqTopic => _kafkaOptions.InventoryEventsDlqTopic;

    protected override async Task<bool> HandleMessageAsync(
        IntegrationEvent integrationEvent,
        ConsumeResult<string, string> consumeResult,
        CancellationToken cancellationToken)
    {
        if (integrationEvent.EventType != EventTypes.OrderCreated)
            return true;

        var payload = IntegrationEventJson.DeserializePayload<OrderCreatedEvent>(integrationEvent.PayloadJson);
        var handled = await _repository.ProcessOrderCreatedAsync(payload, integrationEvent.EventId, cancellationToken)
            .ConfigureAwait(false);

        if (handled)
            await _cache.InvalidateAsync(payload.ProductId, cancellationToken).ConfigureAwait(false);

        return handled;
    }
}
