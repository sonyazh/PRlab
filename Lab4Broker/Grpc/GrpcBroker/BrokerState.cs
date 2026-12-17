using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using Grpc.Core;
using Lab4Broker.Grpc;

namespace GrpcBroker;

internal sealed class BrokerState
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly ConcurrentDictionary<string, TopicState> _topics = new(StringComparer.Ordinal);
    private readonly string _dataDirectory;
    private readonly Dictionary<string, AuthorizedPublisher> _publishers;
    private readonly Channel<StoredMessage> _deliveryQueue = Channel.CreateUnbounded<StoredMessage>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    public ChannelReader<StoredMessage> DeliveryQueue => _deliveryQueue.Reader;

    public BrokerState(string dataDirectory, string credentialsFile)
    {
        _dataDirectory = Path.GetFullPath(dataDirectory);
        LoadTopics();
        _publishers = LoadPublishers(credentialsFile);
    }

    public long Publish(PublishRequest request, string? authorization, string client)
    {
        if (!TryAuthorize(authorization, out var publisher))
        {
            LogRequest(client, request.Topic, "-", "Unauthenticated");
            throw new RpcException(new Status(StatusCode.Unauthenticated, "A valid Bearer token is required."));
        }

        if (!IsValidTopic(request.Topic))
        {
            LogRequest(client, request.Topic, "-", "InvalidArgument");
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Topic name is invalid."));
        }

        if (!publisher!.Topics.Contains(request.Topic))
        {
            LogRequest(client, request.Topic, "-", $"PermissionDenied publisher={publisher.Name}");
            throw new RpcException(new Status(StatusCode.PermissionDenied, "This publisher is not allowed to publish to that topic."));
        }

        if (string.IsNullOrWhiteSpace(request.Sender))
        {
            LogRequest(client, request.Topic, "-", "InvalidArgument");
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Sender must not be empty."));
        }

        if (!string.Equals(request.Sender, publisher.Name, StringComparison.Ordinal))
        {
            LogRequest(client, request.Topic, "-", $"PermissionDenied publisher={publisher.Name}");
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Sender must match the publisher associated with the token."));
        }

        var topic = _topics.GetOrAdd(request.Topic, static _ => new TopicState());
        StoredMessage message;
        lock (topic.Sync)
        {
            message = new StoredMessage(
                topic.Messages.Count + 1L,
                request.Topic,
                request.Sender,
                request.Body,
                DateTimeOffset.UtcNow);
            var updatedMessages = new List<StoredMessage>(topic.Messages) { message };
            try
            {
                SaveTopic(request.Topic, updatedMessages);
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
            {
                Console.Error.WriteLine(
                    $"{DateTimeOffset.UtcNow:O} persistence failed topic={request.Topic} id={message.Id}: {exception}");
                LogRequest(client, request.Topic, message.Id.ToString(), "Internal persistence error");
                throw new RpcException(new Status(StatusCode.Internal, "Could not persist the message."));
            }

            topic.Messages = updatedMessages;
            if (!_deliveryQueue.Writer.TryWrite(message))
            {
                LogRequest(client, request.Topic, message.Id.ToString(), "Unavailable delivery queue closed");
                throw new RpcException(new Status(StatusCode.Unavailable, "The broker is shutting down."));
            }
        }

        LogRequest(client, request.Topic, message.Id.ToString(), "OK");
        return message.Id;
    }

    public Subscription Subscribe(string topicName, string client)
    {
        if (!IsValidTopic(topicName))
        {
            LogRequest(client, topicName, "-", "InvalidArgument");
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Topic name is invalid."));
        }

        var topic = _topics.GetOrAdd(topicName, static _ => new TopicState());
        var subscription = new Subscription(client);
        lock (topic.Sync)
        {
            topic.Subscribers.Add(subscription);
        }

        LogRequest(client, topicName, "-", "Subscribe stream opened");
        return subscription;
    }

    public void RemoveSubscription(string topicName, Subscription subscription)
    {
        if (_topics.TryGetValue(topicName, out var topic))
        {
            lock (topic.Sync)
            {
                topic.Subscribers.Remove(subscription);
            }
        }

        subscription.Queue.Writer.TryComplete();
        LogRequest(subscription.Client, topicName, "-", "Subscribe stream closed");
    }

    public TopicSummary[] ListTopics() =>
        _topics
            .OrderBy(item => item.Key, StringComparer.Ordinal)
            .Select(item => new TopicSummary(item.Key, item.Value.GetSize()))
            .ToArray();

    public Subscription[] GetSubscriptions(string topicName)
    {
        if (!_topics.TryGetValue(topicName, out var topic))
        {
            return [];
        }

        lock (topic.Sync)
        {
            return topic.Subscribers.ToArray();
        }
    }

    public void LogDelivery(string client, string topic, string id, string result) =>
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} delivery client={client} topic={topic} id={id} result={result}");

    public static bool IsValidTopic(string topic) =>
        topic.Length is > 0 and <= 100
        && topic.All(character => char.IsAsciiLetterOrDigit(character) || character is '-' or '_' or '.');

    public void LogRequest(string client, string topic, string id, string result) =>
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} request client={client} topic={topic} id={id} result={result}");

    private bool TryAuthorize(string? authorization, out AuthorizedPublisher? publisher)
    {
        publisher = null;
        const string bearerPrefix = "Bearer ";
        if (authorization is null || !authorization.StartsWith(bearerPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var token = authorization[bearerPrefix.Length..].Trim();
        return token.Length > 0 && _publishers.TryGetValue(token, out publisher);
    }

    private Dictionary<string, AuthorizedPublisher> LoadPublishers(string credentialsFile)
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

            if (!publishers.TryAdd(
                    entry.Token,
                    new AuthorizedPublisher(entry.Publisher, new HashSet<string>(entry.Topics, StringComparer.Ordinal))))
            {
                throw new InvalidDataException($"Duplicate publisher token in {path}");
            }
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

            var messages = JsonSerializer.Deserialize<List<StoredMessage>>(File.ReadAllText(file), JsonOptions)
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

    private void SaveTopic(string topicName, List<StoredMessage> messages)
    {
        var topicPath = Path.Combine(_dataDirectory, $"{topicName}.json");
        var temporaryPath = Path.Combine(_dataDirectory, $"{topicName}.{Guid.NewGuid():N}.tmp");
        try
        {
            using (var file = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                JsonSerializer.Serialize(file, messages, JsonOptions);
                file.Flush(flushToDisk: true);
            }

            File.Move(temporaryPath, topicPath, overwrite: true);
        }
        finally
        {
            if (File.Exists(temporaryPath))
            {
                File.Delete(temporaryPath);
            }
        }
    }

    internal sealed record StoredMessage(long Id, string Topic, string Sender, string Body, DateTimeOffset Time);
    internal sealed record TopicSummary(string Topic, long Size);
    private sealed record AuthorizedPublisher(string Name, HashSet<string> Topics);

    internal sealed class Subscription(string client)
    {
        public string Client { get; } = client;
        public Channel<StoredMessage> Queue { get; } = Channel.CreateBounded<StoredMessage>(
            new BoundedChannelOptions(256)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            });
    }

    private sealed class TopicState(List<StoredMessage>? messages = null)
    {
        public object Sync { get; } = new();
        public List<StoredMessage> Messages { get; set; } = messages ?? [];
        public HashSet<Subscription> Subscribers { get; } = [];

        public long GetSize()
        {
            lock (Sync)
            {
                return Messages.Count;
            }
        }
    }

    private sealed record PublisherTokenConfig(string? Token, string? Publisher, string[]? Topics);
}
