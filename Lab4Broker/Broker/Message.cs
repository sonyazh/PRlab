namespace Broker;

internal sealed record Message(long Id, string Topic, string Sender, string Body, DateTimeOffset Time);

internal sealed record PublishRequest(string? Sender, string? Body);

internal sealed record TopicSummary(string Topic, long Size);
