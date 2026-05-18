using System.Text.Json;
using Confluent.Kafka;
using Ecommerce.Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecommerce.Messaging;

public abstract class KafkaConsumerRunner : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly KafkaOptions _options;
    private readonly ILogger _logger;
    private readonly IIntegrationEventPublisher _publisher;

    protected KafkaConsumerRunner(
        IOptions<KafkaOptions> options,
        ILogger logger,
        IIntegrationEventPublisher publisher)
    {
        _options = options.Value;
        _logger = logger;
        _publisher = publisher;
    }

    protected abstract string Topic { get; }
    protected abstract string ConsumerGroup { get; }
    protected abstract string DlqTopic { get; }

    protected abstract Task<bool> HandleMessageAsync(
        IntegrationEvent integrationEvent,
        ConsumeResult<string, string> consumeResult,
        CancellationToken cancellationToken);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = ConsumerGroup,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            SessionTimeoutMs = 10000,
            MaxPollIntervalMs = 300000
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(Topic);
        _logger.LogInformation("Subscribed to {Topic} with group {Group}", Topic, ConsumerGroup);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result = null;
                try
                {
                    result = consumer.Consume(stoppingToken);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Kafka consume error on {Topic}", Topic);
                    continue;
                }

                if (result?.Message?.Value is null)
                    continue;

                IntegrationEvent? integrationEvent;
                try
                {
                    integrationEvent = JsonSerializer.Deserialize<IntegrationEvent>(result.Message.Value, JsonOptions);
                }
                catch (JsonException ex)
                {
                    _logger.LogError(ex, "Invalid message at offset {Offset}", result.Offset);
                    await SendToDlqAsync(result, null, ex.Message, stoppingToken).ConfigureAwait(false);
                    consumer.Commit(result);
                    continue;
                }

                if (integrationEvent is null)
                    continue;

                var attempt = 0;
                var handled = false;
                while (!handled && attempt < _options.MaxConsumeRetries && !stoppingToken.IsCancellationRequested)
                {
                    attempt++;
                    try
                    {
                        handled = await HandleMessageAsync(integrationEvent, result, stoppingToken).ConfigureAwait(false);
                        if (handled)
                        {
                            consumer.Commit(result);
                            _logger.LogDebug(
                                "Committed offset {Offset} for {EventType} {EventId}",
                                result.Offset,
                                integrationEvent.EventType,
                                integrationEvent.EventId);
                        }
                    }
                    catch (Exception ex) when (attempt < _options.MaxConsumeRetries)
                    {
                        _logger.LogWarning(
                            ex,
                            "Handler failed attempt {Attempt}/{Max} for {EventId}",
                            attempt,
                            _options.MaxConsumeRetries,
                            integrationEvent.EventId);
                        await Task.Delay(TimeSpan.FromMilliseconds(200 * attempt), stoppingToken).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Poison message {EventId}, sending to DLQ", integrationEvent.EventId);
                        await SendToDlqAsync(result, integrationEvent, ex.Message, stoppingToken).ConfigureAwait(false);
                        consumer.Commit(result);
                        handled = true;
                    }
                }
            }
        }
        finally
        {
            consumer.Close();
            _logger.LogInformation("Consumer for {Topic} stopped", Topic);
        }
    }

    private async Task SendToDlqAsync(
        ConsumeResult<string, string> result,
        IntegrationEvent? integrationEvent,
        string error,
        CancellationToken cancellationToken)
    {
        var dlqEvent = new IntegrationEvent(
            integrationEvent?.EventId ?? Guid.NewGuid(),
            integrationEvent?.EventType ?? "Unknown",
            DateTimeOffset.UtcNow,
            IntegrationEventJson.Serialize(new
            {
                OriginalValue = result.Message.Value,
                Error = error,
                result.Topic,
                result.Partition,
                Offset = result.Offset.Value
            }));

        await _publisher.PublishAsync(DlqTopic, result.Message.Key ?? "unknown", dlqEvent, cancellationToken)
            .ConfigureAwait(false);
    }
}
