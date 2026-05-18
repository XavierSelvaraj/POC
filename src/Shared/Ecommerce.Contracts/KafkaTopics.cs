namespace Ecommerce.Contracts;

public static class KafkaTopics
{
    public const string OrderEvents = "order-events";
    public const string InventoryEvents = "inventory-events";
    public const string OrderEventsDlq = "order-events.dlq";
    public const string InventoryEventsDlq = "inventory-events.dlq";
}
