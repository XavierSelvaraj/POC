using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Order.Application;

namespace Order.Infrastructure;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddOrderInfrastructure(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<OrderDbOptions>(options =>
        {
            options.OrderDb = configuration.GetConnectionString("OrderDb")
                ?? throw new InvalidOperationException("Connection string 'OrderDb' is required.");
        });
        services.AddSingleton<OrderRepository>();
        services.AddSingleton<IOrderService>(sp => sp.GetRequiredService<OrderRepository>());
        return services;
    }
}
