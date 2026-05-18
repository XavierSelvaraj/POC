using Ecommerce.Messaging;
using Ecommerce.Resilience;
using Order.Infrastructure;
using Order.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOrderInfrastructure(builder.Configuration);
builder.Services.AddKafkaMessaging(builder.Configuration);
builder.Services.AddEcommerceResilience();

builder.Services.AddHostedService<OutboxRelayWorker>();
builder.Services.AddHostedService<InventoryEventConsumer>();

var host = builder.Build();
host.Run();
