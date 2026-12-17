using Grpc.Core;
using Lab4Broker.Grpc;

namespace GrpcBroker.Services;

internal sealed class BrokerGrpcService(BrokerState broker) : Broker.BrokerBase
{
    public override Task<PublishReply> Publish(PublishRequest request, ServerCallContext context)
    {
        string? authorization = null;
        foreach (var header in context.RequestHeaders)
        {
            if (header.Key.Equals("authorization", StringComparison.OrdinalIgnoreCase))
            {
                authorization = header.Value;
                break;
            }
        }

        var id = broker.Publish(request, authorization, context.Peer);
        return Task.FromResult(new PublishReply { Id = id });
    }

    public override async Task Subscribe(
        SubscribeRequest request,
        IServerStreamWriter<Message> responseStream,
        ServerCallContext context)
    {
        var subscription = broker.Subscribe(request.Topic, context.Peer);
        try
        {
            await foreach (var message in subscription.Queue.Reader.ReadAllAsync(context.CancellationToken))
            {
                await responseStream.WriteAsync(ToProtocolMessage(message));
                broker.LogDelivery(context.Peer, message.Topic, message.Id.ToString(), "delivered");
            }
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            broker.LogDelivery(context.Peer, request.Topic, "-", "subscriber disconnected");
        }
        catch (RpcException exception) when (context.CancellationToken.IsCancellationRequested
                                             && exception.StatusCode == StatusCode.Cancelled)
        {
            broker.LogDelivery(context.Peer, request.Topic, "-", "subscriber disconnected");
        }
        catch (RpcException exception)
        {
            broker.LogDelivery(context.Peer, request.Topic, "-", $"stream failed: {exception.StatusCode}");
        }
        finally
        {
            broker.RemoveSubscription(request.Topic, subscription);
        }
    }

    public override Task<ListTopicsReply> ListTopics(ListTopicsRequest request, ServerCallContext context)
    {
        broker.LogRequest(context.Peer, "-", "-", "OK ListTopics");
        var reply = new ListTopicsReply();
        foreach (var topic in broker.ListTopics())
        {
            reply.Topics.Add(new TopicInfo { Topic = topic.Topic, Size = topic.Size });
        }

        return Task.FromResult(reply);
    }

    private static Message ToProtocolMessage(BrokerState.StoredMessage message)
    {
        var time = message.Time.ToUniversalTime().UtcDateTime;
        return new Message
        {
            Id = message.Id,
            Topic = message.Topic,
            Sender = message.Sender,
            Body = message.Body,
            Time = Google.Protobuf.WellKnownTypes.Timestamp.FromDateTime(time)
        };
    }
}
