using System.Text.Json;

namespace Ecommerce.Contracts;

public static class IntegrationEventJson
{
    private static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    public static string Serialize<T>(T payload) =>
        JsonSerializer.Serialize(payload, Options);

    public static T DeserializePayload<T>(string payloadJson) =>
        JsonSerializer.Deserialize<T>(payloadJson, Options)
        ?? throw new InvalidOperationException($"Failed to deserialize {typeof(T).Name}.");

    public static IntegrationEvent Create<T>(string eventType, T payload, Guid? eventId = null) =>
        new(
            eventId ?? Guid.NewGuid(),
            eventType,
            DateTimeOffset.UtcNow,
            Serialize(payload));
}
