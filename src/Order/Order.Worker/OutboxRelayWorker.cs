using Ecommerce.Contracts;
using Ecommerce.Messaging;
using Microsoft.Extensions.Options;
using Order.Infrastructure;
using Polly;
using Polly.Registry;

namespace Order.Worker;

public sealed class OutboxRelayWorker : BackgroundService
{
    private readonly OrderRepository _repository;
    private readonly IIntegrationEventPublisher _publisher;
    private readonly KafkaOptions _kafkaOptions;
    private readonly ILogger<OutboxRelayWorker> _logger;
    private readonly ResiliencePipeline _pipeline;

    public OutboxRelayWorker(
        OrderRepository repository,
        IIntegrationEventPublisher publisher,
        IOptions<KafkaOptions> kafkaOptions,
        ResiliencePipelineProvider<string> pipelineProvider,
        ILogger<OutboxRelayWorker> logger)
    {
        _repository = repository;
        _publisher = publisher;
        _kafkaOptions = kafkaOptions.Value;
        _logger = logger;
        _pipeline = pipelineProvider.GetPipeline("kafka-publish");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Order outbox relay started");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var batch = await _repository.GetPendingOutboxBatchAsync(20, stoppingToken).ConfigureAwait(false);

                foreach (var message in batch)
                {
                    if (stoppingToken.IsCancellationRequested)
                        break;

                    var integrationEvent = new IntegrationEvent(
                        message.EventId,
                        message.EventType,
                        message.OccurredAt,
                        message.Payload);

                    var orderId = ExtractOrderId(message.Payload);

                    try
                    {
                        await _pipeline.ExecuteAsync(async token =>
                        {
                            await _publisher.PublishAsync(
                                _kafkaOptions.OrderEventsTopic,
                                orderId.ToString(),
                                integrationEvent,
                                token).ConfigureAwait(false);
                        }, stoppingToken).ConfigureAwait(false);

                        await _repository.MarkOutboxSentAsync(message.Id, stoppingToken).ConfigureAwait(false);
                        _logger.LogInformation("Relayed outbox {OutboxId} event {EventId}", message.Id, message.EventId);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to relay outbox {OutboxId}, will retry", message.Id);
                        await _repository.IncrementOutboxRetryAsync(message.Id, stoppingToken).ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogError(ex, "Outbox relay loop error");
            }

            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken).ConfigureAwait(false);
        }
    }

    private static Guid ExtractOrderId(string payloadJson)
    {
        var payload = IntegrationEventJson.DeserializePayload<OrderCreatedEvent>(payloadJson);
        return payload.OrderId;
    }
}
