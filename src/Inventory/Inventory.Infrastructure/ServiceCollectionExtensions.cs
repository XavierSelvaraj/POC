using Inventory.Application;
using Inventory.Infrastructure.Caching;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

namespace Inventory.Infrastructure;

public static class ServiceCollectionExtensions
{
    extension(IServiceCollection services) { 
    
        public IServiceCollection AddInventoryInfrastructure(IConfiguration configuration)
        {
            services.Configure<InventoryDbOptions>(options =>
            {
                options.InventoryDb = configuration.GetConnectionString("InventoryDb")
                    ?? throw new InvalidOperationException("Connection string 'InventoryDb' is required.");
            });
            services.Configure<RedisOptions>(configuration.GetSection(RedisOptions.SectionName));

            services.AddSingleton<InventoryRepository>();
            services.AddSingleton<RedisStockCache>();
            services.AddSingleton<IConnectionMultiplexer>(sp =>
            {
                var redisOptions = sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<RedisOptions>>().Value;
                return ConnectionMultiplexer.Connect(redisOptions.Configuration);
            });
            services.AddSingleton<IInventoryService, CachedInventoryService>();
            return services;
        }
    }
}
