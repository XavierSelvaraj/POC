namespace Ecommerce.Messaging;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:29092";
    public string OrderEventsTopic { get; set; } = Ecommerce.Contracts.KafkaTopics.OrderEvents;
    public string InventoryEventsTopic { get; set; } = Ecommerce.Contracts.KafkaTopics.InventoryEvents;
    public string OrderEventsDlqTopic { get; set; } = Ecommerce.Contracts.KafkaTopics.OrderEventsDlq;
    public string InventoryEventsDlqTopic { get; set; } = Ecommerce.Contracts.KafkaTopics.InventoryEventsDlq;
    public string OrderConsumerGroup { get; set; } = "order-service";
    public string InventoryConsumerGroup { get; set; } = "inventory-service";
    public int MaxConsumeRetries { get; set; } = 5;
}
