namespace Ecommerce.Contracts;

public sealed record IntegrationEvent(
    Guid EventId,
    string EventType,
    DateTimeOffset OccurredAt,
    string PayloadJson);
