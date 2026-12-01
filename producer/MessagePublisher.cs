using MassTransit;
using Models;

namespace Producer;

public class MessagePublisher
{
    private readonly ISendEndpointProvider _sendEndpointProvider;

    public MessagePublisher(ISendEndpointProvider sendEndpointProvider)
    {
        _sendEndpointProvider = sendEndpointProvider;
    }

    public async Task Publish(string content)
    {
        var publishEndpoint = await _sendEndpointProvider.GetSendEndpoint(new Uri("queue:message-queue"));
        await publishEndpoint.Send(new Message { MessageId = Guid.NewGuid(), Content = content });
    }
}