using System.Net.Http.Json;
using System.Net.Http.Headers;
using System.Text.Json;

if (args.Length != 4 || !Uri.TryCreate(args[0], UriKind.Absolute, out var broker))
{
    Console.Error.WriteLine("Usage: Publisher <broker-url> <topic> <sender> <token>");
    return 2;
}

var topic = Uri.EscapeDataString(args[1]);
var sender = args[2];
var endpoint = new Uri(broker, $"topics/{topic}/messages");
using var client = new HttpClient();
client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", args[3]);

Console.WriteLine($"Publishing to [{args[1]}] as {sender}. Type a line and press Enter; Ctrl+C exits.");
while (true)
{
    var line = Console.ReadLine();
    if (line is null)
    {
        break;
    }

    try
    {
        using var response = await client.PostAsJsonAsync(endpoint, new PublishRequest(sender, line));
        if (!response.IsSuccessStatusCode)
        {
            var error = await response.Content.ReadAsStringAsync();
            Console.Error.WriteLine($"Broker returned {(int)response.StatusCode}: {error}");
            continue;
        }

        var message = await response.Content.ReadFromJsonAsync<Message>();
        if (message is null)
        {
            Console.Error.WriteLine("Broker returned an empty message.");
            continue;
        }

        Console.WriteLine($"Accepted message #{message.Id} at {message.Time:O}");
    }
    catch (HttpRequestException exception)
    {
        Console.Error.WriteLine($"Could not reach the broker: {exception.Message}");
    }
    catch (JsonException exception)
    {
        Console.Error.WriteLine($"Broker returned invalid JSON: {exception.Message}");
    }
}

return 0;

internal sealed record PublishRequest(string Sender, string Body);

internal sealed record Message(long Id, string Topic, string Sender, string Body, DateTimeOffset Time);
