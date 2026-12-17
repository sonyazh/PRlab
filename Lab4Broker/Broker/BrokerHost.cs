using System.Collections.Concurrent;
using System.Net;
using System.Text.Json;
using System.Threading.Channels;

namespace Broker;

internal sealed class BrokerHost
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly HttpListener _listener = new();
    private readonly ConcurrentDictionary<string, TopicState> _topics = new(StringComparer.Ordinal);
    private readonly Channel<Message> _deliveryQueue = Channel.CreateUnbounded<Message>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });
    private readonly string _dataDirectory;
    private readonly Dictionary<string, AuthorizedPublisher> _publishers;

    public BrokerHost(string prefix, string dataDirectory, string credentialsFile)
    {
        _listener.Prefixes.Add(prefix);
        _dataDirectory = Path.GetFullPath(dataDirectory);
        LoadTopics();
        _publishers = LoadPublishers(credentialsFile);
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        _listener.Start();
        using var registration = cancellationToken.Register(_listener.Stop);
        Console.WriteLine($"Broker listening at {_listener.Prefixes.First()} (Ctrl+C to stop)");

        var deliveryTask = DeliverAsync();
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                HttpListenerContext context;
                try
                {
                    context = await _listener.GetContextAsync();
                }
                catch (HttpListenerException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                _ = HandleRequestAsync(context);
            }
        }
        finally
        {
            _deliveryQueue.Writer.TryComplete();
            await deliveryTask;
            _listener.Close();
        }
    }

    private async Task HandleRequestAsync(HttpListenerContext context)
    {
        var client = context.Request.RemoteEndPoint?.ToString() ?? "unknown";
        var path = context.Request.Url?.AbsolutePath ?? "/";
        var parts = path.Split('/', StringSplitOptions.RemoveEmptyEntries);

        try
        {
            if (context.Request.HttpMethod == "POST"
                && parts.Length == 3
                && parts[0] == "topics"
                && parts[2] == "messages")
            {
                await PublishAsync(context, client, Uri.UnescapeDataString(parts[1]));
                return;
            }

            if (context.Request.HttpMethod == "GET"
                && parts.Length == 3
                && parts[0] == "topics"
                && parts[2] == "stream")
            {
                await SubscribeAsync(context, client, Uri.UnescapeDataString(parts[1]));
                return;
            }

            if (context.Request.HttpMethod == "GET" && parts.Length == 1 && parts[0] == "topics")
            {
                var topics = _topics
                    .OrderBy(item => item.Key, StringComparer.Ordinal)
                    .Select(item => new TopicSummary(item.Key, item.Value.GetSize()))
                    .ToArray();
                await WriteJsonAsync(context.Response, HttpStatusCode.OK, topics);
                LogRequest(client, "-", "-", "200 OK");
                return;
            }

            await WriteErrorAsync(context.Response, HttpStatusCode.NotFound, "Unknown endpoint.");
            LogRequest(client, "-", "-", "404 Not Found");
        }
        catch (JsonException exception)
        {
            await TryWriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Request body must be valid JSON.");
            LogRequest(client, TopicFrom(parts), "-", $"400 Bad Request: {exception.Message}");
        }
        catch (ArgumentException exception)
        {
            await TryWriteErrorAsync(context.Response, HttpStatusCode.BadRequest, exception.Message);
            LogRequest(client, TopicFrom(parts), "-", $"400 Bad Request: {exception.Message}");
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine($"Request failed for {client} {path}: {exception}");
            await TryWriteErrorAsync(context.Response, HttpStatusCode.InternalServerError, "The broker could not process the request.");
            LogRequest(client, TopicFrom(parts), "-", "500 Internal Server Error");
        }
    }

    private async Task PublishAsync(HttpListenerContext context, string client, string topicName)
    {
        if (!TryAuthorize(context.Request, out var publisher))
        {
            context.Response.Headers["WWW-Authenticate"] = "Bearer";
            await WriteErrorAsync(context.Response, HttpStatusCode.Unauthorized, "A valid Bearer token is required.");
            LogRequest(client, topicName, "-", "401 Unauthorized");
            return;
        }

        if (!IsValidTopic(topicName))
        {
            await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Topic name is invalid.");
            LogRequest(client, topicName, "-", "400 Bad Request");
            return;
        }

        if (!publisher!.Topics.Contains(topicName))
        {
            await WriteErrorAsync(context.Response, HttpStatusCode.Forbidden, "This publisher is not allowed to publish to that topic.");
            LogRequest(client, topicName, "-", $"403 Forbidden publisher={publisher.Name}");
            return;
        }

        var request = await JsonSerializer.DeserializeAsync<PublishRequest>(
            context.Request.InputStream, JsonOptions);
        if (request?.Sender is null || request.Body is null || string.IsNullOrWhiteSpace(request.Sender))
        {
            await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "JSON must contain non-empty sender and a body.");
            LogRequest(client, topicName, "-", "400 Bad Request");
            return;
        }

        if (!string.Equals(request.Sender, publisher.Name, StringComparison.Ordinal))
        {
            await WriteErrorAsync(context.Response, HttpStatusCode.Forbidden, "The sender must match the publisher associated with the token.");
            LogRequest(client, topicName, "-", $"403 Forbidden publisher={publisher.Name}");
            return;
        }

        var topic = _topics.GetOrAdd(topicName, static _ => new TopicState());
        Message message;
        lock (topic.Sync)
        {
            message = new Message(topic.Messages.Count + 1L, topicName, request.Sender, request.Body, DateTimeOffset.UtcNow);
            var updatedMessages = new List<Message>(topic.Messages) { message };
            SaveTopic(topicName, updatedMessages);
            topic.Messages = updatedMessages;
            if (!_deliveryQueue.Writer.TryWrite(message))
            {
                throw new InvalidOperationException("The broker delivery queue is closed.");
            }
        }

        await WriteJsonAsync(context.Response, HttpStatusCode.Accepted, message);
        LogRequest(client, topicName, message.Id.ToString(), "202 Accepted");
    }

    private async Task SubscribeAsync(HttpListenerContext context, string client, string topicName)
    {
        if (!IsValidTopic(topicName))
        {
            await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Topic name is invalid.");
            LogRequest(client, topicName, "-", "400 Bad Request");
            return;
        }

        var topic = _topics.GetOrAdd(topicName, static _ => new TopicState());
        var subscription = new Subscription(client);
        lock (topic.Sync)
        {
            topic.Subscribers.Add(subscription);
        }

        var response = context.Response;
        response.StatusCode = (int)HttpStatusCode.OK;
        response.ContentType = "application/x-ndjson; charset=utf-8";
        response.SendChunked = true;
        response.KeepAlive = true;
        response.Headers[HttpResponseHeader.CacheControl] = "no-cache";
        LogRequest(client, topicName, "-", "200 OK (stream opened)");

        try
        {
            await foreach (var message in subscription.Queue.Reader.ReadAllAsync())
            {
                var bytes = JsonSerializer.SerializeToUtf8Bytes(message, JsonOptions);
                await response.OutputStream.WriteAsync(bytes);
                await response.OutputStream.WriteAsync("\n"u8.ToArray());
                await response.OutputStream.FlushAsync();
                LogDelivery(client, topicName, message.Id.ToString(), "delivered");
            }
        }
        catch (Exception exception) when (exception is IOException or HttpListenerException or ObjectDisposedException)
        {
            LogDelivery(client, topicName, "-", $"disconnected: {exception.Message}");
        }
        finally
        {
            lock (topic.Sync)
            {
                topic.Subscribers.Remove(subscription);
            }

            subscription.Queue.Writer.TryComplete();
            response.Close();
            LogRequest(client, topicName, "-", "stream closed");
        }
    }

    private async Task DeliverAsync()
    {
        await foreach (var message in _deliveryQueue.Reader.ReadAllAsync())
        {
            if (!_topics.TryGetValue(message.Topic, out var topic))
            {
                continue;
            }

            Subscription[] subscribers;
            lock (topic.Sync)
            {
                subscribers = topic.Subscribers.ToArray();
            }

            foreach (var subscriber in subscribers)
            {
                if (!subscriber.Queue.Writer.TryWrite(message))
                {
                    lock (topic.Sync)
                    {
                        topic.Subscribers.Remove(subscriber);
                    }

                    subscriber.Queue.Writer.TryComplete();
                    LogDelivery(subscriber.Client, message.Topic, message.Id.ToString(), "subscriber queue closed");
                }
            }
        }
    }

    private static bool IsValidTopic(string topic) =>
        topic.Length is > 0 and <= 100
        && topic.All(character => char.IsAsciiLetterOrDigit(character) || character is '-' or '_' or '.');

    private bool TryAuthorize(HttpListenerRequest request, out AuthorizedPublisher? publisher)
    {
        publisher = null;
        var authorization = request.Headers["Authorization"];
        const string bearerPrefix = "Bearer ";
        if (authorization is null || !authorization.StartsWith(bearerPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var token = authorization[bearerPrefix.Length..].Trim();
        return token.Length > 0 && _publishers.TryGetValue(token, out publisher);
    }

    private static Dictionary<string, AuthorizedPublisher> LoadPublishers(string credentialsFile)
    {
        var path = Path.GetFullPath(credentialsFile);
        var entries = JsonSerializer.Deserialize<List<PublisherTokenConfig>>(File.ReadAllText(path), JsonOptions)
            ?? throw new InvalidDataException($"Could not read publisher credentials from {path}");
        var publishers = new Dictionary<string, AuthorizedPublisher>(StringComparer.Ordinal);

        foreach (var entry in entries)
        {
            if (string.IsNullOrWhiteSpace(entry.Token)
                || string.IsNullOrWhiteSpace(entry.Publisher)
                || entry.Topics is null
                || entry.Topics.Any(topic => !IsValidTopic(topic)))
            {
                throw new InvalidDataException($"Invalid publisher credential entry in {path}");
            }

            if (publishers.ContainsKey(entry.Token))
            {
                throw new InvalidDataException($"Duplicate publisher token in {path}");
            }

            publishers.Add(
                entry.Token,
                new AuthorizedPublisher(entry.Publisher, new HashSet<string>(entry.Topics, StringComparer.Ordinal)));
        }

        return publishers;
    }

    private void LoadTopics()
    {
        Directory.CreateDirectory(_dataDirectory);
        foreach (var file in Directory.EnumerateFiles(_dataDirectory, "*.json"))
        {
            var topicName = Path.GetFileNameWithoutExtension(file);
            if (!IsValidTopic(topicName))
            {
                throw new InvalidDataException($"Invalid topic filename in broker data: {file}");
            }

            var messages = JsonSerializer.Deserialize<List<Message>>(File.ReadAllText(file), JsonOptions)
                ?? throw new InvalidDataException($"Could not read messages from {file}");
            for (var index = 0; index < messages.Count; index++)
            {
                var message = messages[index];
                if (message is null
                    || message.Id != index + 1L
                    || message.Topic != topicName
                    || string.IsNullOrWhiteSpace(message.Sender)
                    || message.Body is null)
                {
                    throw new InvalidDataException($"Invalid message data in {file}");
                }
            }

            _topics[topicName] = new TopicState(messages);
        }
    }

    private void SaveTopic(string topicName, List<Message> messages)
    {
        var topicPath = Path.Combine(_dataDirectory, $"{topicName}.json");
        var temporaryPath = Path.Combine(_dataDirectory, $"{topicName}.{Guid.NewGuid():N}.tmp");
        using (var file = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            JsonSerializer.Serialize(file, messages, JsonOptions);
            file.Flush(flushToDisk: true);
        }

        File.Move(temporaryPath, topicPath, overwrite: true);
    }

    private static string TopicFrom(string[] parts) =>
        parts.Length > 1 && parts[0] == "topics" ? Uri.UnescapeDataString(parts[1]) : "-";

    private static async Task WriteJsonAsync(HttpListenerResponse response, HttpStatusCode status, object value)
    {
        response.StatusCode = (int)status;
        response.ContentType = "application/json; charset=utf-8";
        await JsonSerializer.SerializeAsync(response.OutputStream, value, JsonOptions);
        response.Close();
    }

    private static Task WriteErrorAsync(HttpListenerResponse response, HttpStatusCode status, string message) =>
        WriteJsonAsync(response, status, new { error = message });

    private static async Task TryWriteErrorAsync(HttpListenerResponse response, HttpStatusCode status, string message)
    {
        try
        {
            await WriteErrorAsync(response, status, message);
        }
        catch (Exception exception) when (exception is IOException or HttpListenerException or ObjectDisposedException)
        {
            Console.Error.WriteLine($"Could not send HTTP error response: {exception.Message}");
        }
    }

    private static void LogRequest(string client, string topic, string id, string result) =>
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} request client={client} topic={topic} id={id} result={result}");

    private static void LogDelivery(string client, string topic, string id, string result) =>
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} delivery client={client} topic={topic} id={id} result={result}");

    private sealed class TopicState
    {
        public object Sync { get; } = new();
        public List<Message> Messages { get; set; }
        public HashSet<Subscription> Subscribers { get; } = [];

        public TopicState(List<Message>? messages = null)
        {
            Messages = messages ?? [];
        }

        public long GetSize()
        {
            lock (Sync)
            {
                return Messages.Count;
            }
        }
    }

    private sealed record AuthorizedPublisher(string Name, HashSet<string> Topics);

    private sealed class Subscription(string client)
    {
        public string Client { get; } = client;
        public Channel<Message> Queue { get; } = Channel.CreateBounded<Message>(
            new BoundedChannelOptions(256)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            });
    }
}
