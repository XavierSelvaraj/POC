using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Ecommerce.Messaging;

public static class ServiceCollectionExtensions
{ 
    extension(IServiceCollection services)
    {
        public IServiceCollection AddKafkaMessaging(IConfiguration configuration)
        {
            services.Configure<KafkaOptions>(configuration.GetSection(KafkaOptions.SectionName));
            services.AddSingleton<IIntegrationEventPublisher, KafkaEventPublisher>();
            return services;
        }

    }
    
}
