using GrpcBroker;
using GrpcBroker.Services;
using Microsoft.AspNetCore.Server.Kestrel.Core;

if (args.Length > 0 && (!int.TryParse(args[0], out var parsedPort) || parsedPort is < 1 or > 65535))
{
    Console.Error.WriteLine("Usage: GrpcBroker [port] [data-directory] [credentials-file]");
    return 2;
}

var port = args.Length > 0 ? int.Parse(args[0]) : 5001;
var dataDirectory = args.Length > 1 ? args[1] : "grpc-data";
var credentialsFile = args.Length > 2 ? args[2] : "publishers.example.json";

var builder = WebApplication.CreateBuilder([]);
builder.WebHost.ConfigureKestrel(options =>
{
    options.ListenAnyIP(port, endpoint => endpoint.Protocols = HttpProtocols.Http2);
});
builder.Services.AddGrpc();
builder.Services.AddSingleton(new BrokerState(dataDirectory, credentialsFile));
builder.Services.AddHostedService<DeliveryWorker>();

var app = builder.Build();
app.MapGrpcService<BrokerGrpcService>();
app.Lifetime.ApplicationStarted.Register(() =>
    Console.WriteLine($"gRPC broker listening on all network interfaces at port {port}. Press Ctrl+C to stop."));
await app.RunAsync();
return 0;

