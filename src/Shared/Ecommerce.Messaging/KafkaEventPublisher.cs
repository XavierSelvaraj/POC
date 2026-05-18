using System.Text.Json;
using Confluent.Kafka;
using Ecommerce.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecommerce.Messaging;

public sealed class KafkaEventPublisher : IIntegrationEventPublisher, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    private readonly IProducer<string, string> _producer;
    private readonly ILogger<KafkaEventPublisher> _logger;

    public KafkaEventPublisher(IOptions<KafkaOptions> options, ILogger<KafkaEventPublisher> logger)
    {
        _logger = logger;
        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 10,
            RetryBackoffMs = 200
        };
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(string topic, string key, IntegrationEvent integrationEvent, CancellationToken cancellationToken = default)
    {
        var value = JsonSerializer.Serialize(integrationEvent, JsonOptions);
        var message = new Message<string, string> { Key = key, Value = value };

        var result = await _producer.ProduceAsync(topic, message, cancellationToken).ConfigureAwait(false);
        _logger.LogInformation(
            "Published {EventType} to {Topic} partition {Partition} offset {Offset}",
            integrationEvent.EventType,
            topic,
            result.Partition.Value,
            result.Offset.Value);
    }

    public void Dispose() => _producer.Dispose();
}
