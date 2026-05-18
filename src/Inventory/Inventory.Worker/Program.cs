using Ecommerce.Messaging;
using Ecommerce.Resilience;
using Inventory.Infrastructure;
using Inventory.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddInventoryInfrastructure(builder.Configuration);
builder.Services.AddKafkaMessaging(builder.Configuration);
builder.Services.AddEcommerceResilience();

builder.Services.AddHostedService<OutboxRelayWorker>();
builder.Services.AddHostedService<OrderCreatedConsumer>();

var host = builder.Build();
host.Run();
