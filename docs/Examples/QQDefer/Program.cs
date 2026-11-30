// RabbitMQ AMQP 1.0 client: https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client
// RabbitMQ AMQP 1.0 .NET Example - Deferring a message with IContext.Defer() (deferral token)
// Requires RabbitMQ 4.4+ and a quorum queue.
// Full path example: https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client/tree/main/docs/Examples/QQDefer/

using System.Diagnostics;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using Trace = Amqp.Trace;
using TraceLevel = Amqp.TraceLevel;

Trace.TraceLevel = TraceLevel.Information;
ConsoleTraceListener consoleListener = new();
Trace.TraceListener = (l, f, a) =>
    consoleListener.WriteLine($"[{DateTime.Now:HH:mm:ss}] [{l}] - {f}");

const string queueName = "qq-defer-queue";
const string deferralToken = "order-42";
TimeSpan delay = TimeSpan.FromSeconds(5);

IEnvironment environment = AmqpEnvironment.Create(
    ConnectionSettingsBuilder.Create().ContainerId("qq-defer-example").Build());
IConnection connection = await environment.CreateConnectionAsync().ConfigureAwait(false);

IManagement management = connection.Management();
await management.Queue(queueName).Type(QueueType.QUORUM).DeclareAsync().ConfigureAwait(false);

IPublisher publisher = await connection.PublisherBuilder().Queue(queueName)
    .BuildAsync().ConfigureAwait(false);
await publisher.PublishAsync(new AmqpMessage("process me later")).ConfigureAwait(false);

ManualResetEventSlim done = new(false);
int deliveries = 0;
IConsumer consumer = await connection.ConsumerBuilder().Queue(queueName)
    .MessageHandler((context, message) =>
    {
        if (Interlocked.Increment(ref deliveries) == 1)
        {
            // Not ready yet: park the message under a token and get it back in 'delay'.
            // Defer sets x-opt-delivery-time (now + delay) and x-opt-deferral-token.
            // Invalid arguments (empty or > 256 bytes token, delay <= 0, time in the past)
            // throw before the message is settled; a broker older than 4.4 throws NotSupportedException.
            Trace.WriteLine(TraceLevel.Information,
                $"[Consumer] received '{message.BodyAsString()}', deferring it for {delay.TotalSeconds}s");
            try
            {
                context.Defer(deferralToken, delay);
            }
            catch (NotSupportedException e)
            {
                Trace.WriteLine(TraceLevel.Error, $"[Consumer] {e.Message}");
                context.Accept();
                done.Set();
            }

            // The absolute-time overload is equivalent:
            // context.Defer(deferralToken, DateTimeOffset.UtcNow.Add(delay));
        }
        else
        {
            Trace.WriteLine(TraceLevel.Information,
                $"[Consumer] redelivered '{message.BodyAsString()}', token: {message.Annotation("x-opt-deferral-token")}");
            context.Accept();
            done.Set();
        }

        return Task.CompletedTask;
    }).BuildAndStartAsync().ConfigureAwait(false);

done.Wait(delay + TimeSpan.FromSeconds(30));

Console.WriteLine("Press any key to delete the queue and close the environment.");
Console.ReadKey();
await publisher.CloseAsync().ConfigureAwait(false);
await consumer.CloseAsync().ConfigureAwait(false);
await management.Queue(queueName).DeleteAsync().ConfigureAwait(false);
await environment.CloseAsync().ConfigureAwait(false);
