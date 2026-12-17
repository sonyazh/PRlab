namespace Broker;

internal static class Program
{
    private static async Task Main(string[] args)
    {
        var prefix = args.Length > 0 ? args[0] : "http://localhost:5050/";
        var dataDirectory = args.Length > 1 ? args[1] : "data";
        var credentialsFile = args.Length > 2 ? args[2] : "publishers.example.json";
        using var shutdown = new CancellationTokenSource();
        Console.CancelKeyPress += (_, eventArgs) =>
        {
            eventArgs.Cancel = true;
            shutdown.Cancel();
        };

        var host = new BrokerHost(prefix, dataDirectory, credentialsFile);
        await host.RunAsync(shutdown.Token);
    }
}
