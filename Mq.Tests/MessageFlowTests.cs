using System;
using System.Threading.Tasks;
using MassTransit;
using MassTransit.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

using Consumer;
using Models;
using Producer;

namespace Mq.Tests;

public class MessageFlowTests
{
    [Fact]
    public async Task Publisher_sends_message_with_expected_content_and_id()
    {
        await using var provider = BuildProvider();
        var harness = provider.GetRequiredService<ITestHarness>();
        await harness.Start();

        var publisher = provider.GetRequiredService<MessagePublisher>();
        const string content = "Проверка отправки";

        await publisher.Publish(content);

        Assert.True(
            await harness.Sent.Any<Message>(x =>
                x.Context.Message.Content == content &&
                x.Context.Message.MessageId != Guid.Empty),
            "MessagePublisher не отправил Message с ожидаемым содержимым и непустым MessageId.");
    }

    [Fact]
    public async Task Message_sent_by_publisher_reaches_consumer()
    {
        await using var provider = BuildProvider();
        var harness = provider.GetRequiredService<ITestHarness>();
        await harness.Start();

        var publisher = provider.GetRequiredService<MessagePublisher>();
        var consumerHarness = harness.GetConsumerHarness<MessageConsumer>();
        const string content = "Проверка доставки в consumer";

        await publisher.Publish(content);

        Assert.True(
            await consumerHarness.Consumed.Any<Message>(x =>
                x.Context.Message.Content == content),
            "MessageConsumer не получил сообщение, отправленное через message-queue.");
    }

    private static ServiceProvider BuildProvider()
    {
        return new ServiceCollection()
            .AddScoped<MessagePublisher>()
            .AddMassTransitTestHarness(config =>
            {
                config.SetTestTimeouts(
                    testTimeout: TimeSpan.FromSeconds(30),
                    testInactivityTimeout: TimeSpan.FromSeconds(5));

                config.AddConsumer<MessageConsumer>();

                config.UsingInMemory((context, cfg) =>
                {
                    cfg.ReceiveEndpoint("message-queue", endpoint =>
                    {
                        endpoint.UseInMemoryOutbox(context);
                        endpoint.ConfigureConsumer<MessageConsumer>(context);
                    });
                });
            })
            .BuildServiceProvider();
    }
}