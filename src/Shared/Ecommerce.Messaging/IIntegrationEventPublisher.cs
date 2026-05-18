using Ecommerce.Contracts;

namespace Ecommerce.Messaging;

public interface IIntegrationEventPublisher
{
    Task PublishAsync(string topic, string key, IntegrationEvent integrationEvent, CancellationToken cancellationToken = default);
}
