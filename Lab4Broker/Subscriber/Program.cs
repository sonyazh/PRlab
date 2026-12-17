using System.Net.Http.Headers;
using System.Text.Json;

if (args.Length != 2 || !Uri.TryCreate(args[0], UriKind.Absolute, out var broker))
{
    Console.Error.WriteLine("Usage: Subscriber <broker-url> <topic>");
    return 2;
}

using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    shutdown.Cancel();
};

var topic = Uri.EscapeDataString(args[1]);
var endpoint = new Uri(broker, $"topics/{topic}/stream");
using var client = new HttpClient { Timeout = Timeout.InfiniteTimeSpan };
using var request = new HttpRequestMessage(HttpMethod.Get, endpoint);
request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/x-ndjson"));
var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

try
{
    using var response = await client.SendAsync(
        request,
        HttpCompletionOption.ResponseHeadersRead,
        shutdown.Token);
    if (!response.IsSuccessStatusCode)
    {
        var error = await response.Content.ReadAsStringAsync(shutdown.Token);
        Console.Error.WriteLine($"Broker returned {(int)response.StatusCode}: {error}");
        return 1;
    }

    Console.WriteLine($"Listening to [{args[1]}]. Press Ctrl+C to stop.");
    await using var stream = await response.Content.ReadAsStreamAsync(shutdown.Token);
    using var reader = new StreamReader(stream);
    while (!shutdown.IsCancellationRequested)
    {
        var line = await reader.ReadLineAsync(shutdown.Token);
        if (line is null)
        {
            break;
        }

        var message = JsonSerializer.Deserialize<Message>(line, jsonOptions);
        if (message is not null)
        {
            Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
        }
    }
}
catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
{
}
catch (HttpRequestException exception)
{
    Console.Error.WriteLine($"Could not connect to the broker: {exception.Message}");
    return 1;
}
catch (JsonException exception)
{
    Console.Error.WriteLine($"Broker sent invalid JSON: {exception.Message}");
    return 1;
}

return 0;

internal sealed record Message(long Id, string Topic, string Sender, string Body, DateTimeOffset Time);
