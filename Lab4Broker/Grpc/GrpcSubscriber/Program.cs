using Grpc.Core;
using Grpc.Net.Client;
using Lab4Broker.Grpc;

AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

if (args.Length != 2 || !Uri.TryCreate(args[0], UriKind.Absolute, out _))
{
    Console.Error.WriteLine("Usage: GrpcSubscriber <broker-address> <topic>");
    return 2;
}

using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    shutdown.Cancel();
};

using var channel = GrpcChannel.ForAddress(args[0]);
var client = new Broker.BrokerClient(channel);
using var call = client.Subscribe(new SubscribeRequest { Topic = args[1] });
Console.WriteLine($"Listening to [{args[1]}]. Press Ctrl+C to stop.");

try
{
    while (await call.ResponseStream.MoveNext(shutdown.Token))
    {
        var message = call.ResponseStream.Current;
        Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
    }
}
catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
{
}
catch (RpcException exception) when (shutdown.IsCancellationRequested && exception.StatusCode == StatusCode.Cancelled)
{
}
catch (RpcException exception)
{
    Console.Error.WriteLine($"gRPC subscription failed ({exception.StatusCode}): {exception.Status.Detail}");
    return 1;
}

return 0;
