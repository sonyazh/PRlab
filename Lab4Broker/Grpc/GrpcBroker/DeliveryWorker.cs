namespace GrpcBroker;

internal sealed class DeliveryWorker(BrokerState broker) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var message in broker.DeliveryQueue.ReadAllAsync(stoppingToken))
        {
            var subscription = broker.GetSubscriptions(message.Topic);
            foreach (var subscriber in subscription)
            {
                if (!subscriber.Queue.Writer.TryWrite(message))
                {
                    broker.RemoveSubscription(message.Topic, subscriber);
                    broker.LogDelivery(subscriber.Client, message.Topic, message.Id.ToString(), "subscriber queue full; disconnected");
                }
            }
        }
    }
}
