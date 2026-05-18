using Confluent.Kafka;
using Ecommerce.Contracts;
using Ecommerce.Messaging;
using Microsoft.Extensions.Options;
using Order.Infrastructure;

namespace Order.Worker;

public sealed class InventoryEventConsumer : KafkaConsumerRunner
{
    private readonly OrderRepository _repository;
    private readonly KafkaOptions _kafkaOptions;

    public InventoryEventConsumer(
        IOptions<KafkaOptions> options,
        IIntegrationEventPublisher publisher,
        OrderRepository repository,
        ILogger<InventoryEventConsumer> logger)
        : base(options, logger, publisher)
    {
        _repository = repository;
        _kafkaOptions = options.Value;
    }

    protected override string Topic => _kafkaOptions.InventoryEventsTopic;
    protected override string ConsumerGroup => $"{_kafkaOptions.OrderConsumerGroup}-inventory";
    protected override string DlqTopic => _kafkaOptions.OrderEventsDlqTopic;

    protected override async Task<bool> HandleMessageAsync(
        IntegrationEvent integrationEvent,
        ConsumeResult<string, string> consumeResult,
        CancellationToken cancellationToken)
    {
        return integrationEvent.EventType switch
        {
            EventTypes.StockReserved => await HandleStockReservedAsync(integrationEvent, cancellationToken).ConfigureAwait(false),
            EventTypes.StockReservationFailed => await HandleStockReservationFailedAsync(integrationEvent, cancellationToken).ConfigureAwait(false),
            _ => true
        };
    }

    private async Task<bool> HandleStockReservedAsync(IntegrationEvent integrationEvent, CancellationToken cancellationToken)
    {
        var payload = IntegrationEventJson.DeserializePayload<StockReservedEvent>(integrationEvent.PayloadJson);
        return await _repository.TryProcessInboundEventAsync(
            integrationEvent.EventId,
            integrationEvent.EventType,
            payload.OrderId,
            OrderStatus.Confirmed,
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> HandleStockReservationFailedAsync(IntegrationEvent integrationEvent, CancellationToken cancellationToken)
    {
        var payload = IntegrationEventJson.DeserializePayload<StockReservationFailedEvent>(integrationEvent.PayloadJson);
        return await _repository.TryProcessInboundEventAsync(
            integrationEvent.EventId,
            integrationEvent.EventType,
            payload.OrderId,
            OrderStatus.Cancelled,
            cancellationToken).ConfigureAwait(false);
    }
}
