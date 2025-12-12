using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System;
using System.Threading.Tasks;

namespace KafkaDemo;

public record MyEvent(string Text);

// Consumer that handles MyEvent
public class MyEventConsumer : IConsumer<MyEvent>
{
    public Task Consume(ConsumeContext<MyEvent> context)
    {
        Console.WriteLine($"📥 Received event: {context.Message.Text}");
        return Task.CompletedTask;
    }
}

public class Program
{
    public static async Task Main(string[] args)
    {
        var builder = Host.CreateDefaultBuilder(args);

        builder.ConfigureServices((context, services) =>
        {
            services.AddMassTransit(x =>
            {
                // Base bus (InMemory for testing)
                x.UsingInMemory((ctx, cfg) => { });

                // Rider for Kafka
                x.AddRider(rider =>
                {
                    // Register consumer
                    rider.AddConsumer<MyEventConsumer>();

                    // Producer
                    rider.AddProducer<MyEvent>("demo-topic");

                    // Kafka configuration
                    rider.UsingKafka((ctx, k) =>
                    {
                        k.Host("172.18.0.6:9092");

                        // Attach consumer to topic
                        k.TopicEndpoint<MyEvent>("demo-topic", "demo-group", e =>
                        {
                            e.ConfigureConsumer<MyEventConsumer>(ctx);
                        });
                    });
                });
            });
        });

        var app = builder.Build();
        await app.StartAsync();

        Console.WriteLine("🚀 App started. Press Enter to send event...");
        Console.ReadLine();

        using var scope = app.Services.CreateScope();
        var producer = scope.ServiceProvider.GetRequiredService<ITopicProducer<MyEvent>>();
        await producer.Produce(new MyEvent("Hello, this is a test event"));

        Console.WriteLine("📨 Event sent to Kafka. Press Enter to exit...");
        Console.ReadLine();

        await app.StopAsync();
    }
}