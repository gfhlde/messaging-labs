var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton(new DbConnectionFactory(
    builder.Configuration.GetConnectionString("Postgres")!));

builder.Services.AddSingleton<OrderEventHandler>();

builder.Services.AddHostedService<DbInitializer>();
builder.Services.AddHostedService<RabbitConsumerService>();

await builder.Build().RunAsync();
