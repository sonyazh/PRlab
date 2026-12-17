using Grpc.Core;
using Grpc.Net.Client;
using Lab4Broker.Grpc;

AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

if (args.Length == 2 && args[0] == "--list")
{
    using var listChannel = GrpcChannel.ForAddress(args[1]);
    var listClient = new Broker.BrokerClient(listChannel);
    try
    {
        var topics = await listClient.ListTopicsAsync(new ListTopicsRequest());
        foreach (var topic in topics.Topics)
        {
            Console.WriteLine($"{topic.Topic}: {topic.Size}");
        }

        return 0;
    }
    catch (RpcException exception)
    {
        Console.Error.WriteLine($"gRPC request failed ({exception.StatusCode}): {exception.Status.Detail}");
        return 1;
    }
}

if (args.Length != 4 || !Uri.TryCreate(args[0], UriKind.Absolute, out _))
{
    Console.Error.WriteLine("Usage: GrpcPublisher <broker-address> <topic> <sender> <token>");
    Console.Error.WriteLine("       GrpcPublisher --list <broker-address>");
    return 2;
}

using var channel = GrpcChannel.ForAddress(args[0]);
var client = new Broker.BrokerClient(channel);
var metadata = new Metadata { { "authorization", $"Bearer {args[3]}" } };
Console.WriteLine($"Publishing to [{args[1]}] as {args[2]}. Type a line and press Enter; Ctrl+C exits.");

while (true)
{
    var line = Console.ReadLine();
    if (line is null)
    {
        break;
    }

    try
    {
        var reply = await client.PublishAsync(
            new PublishRequest { Topic = args[1], Sender = args[2], Body = line },
            metadata);
        Console.WriteLine($"Accepted message #{reply.Id}");
    }
    catch (RpcException exception)
    {
        Console.Error.WriteLine($"gRPC request failed ({exception.StatusCode}): {exception.Status.Detail}");
        return 1;
    }
}

return 0;
