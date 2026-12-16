// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

// RabbitMQ AMQP 1.0 client: https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client
// This client is a wrapper over the AMQP.Net Lite library:
// - It is meant to be used with RabbitMQ 4.x.
// - It provides an AMQP 1.0 implementation of the RabbitMQ concepts such as exchanges,
// queues, bindings, publishers, and consumers.
// - It provides management APIs to manage RabbitMQ topology via AMQP 1.0.
// - It provides connection recovery and publisher confirms.
// - It provides tracing and metrics capabilities.
// RabbitMQ AMQP 1.0 info: https://www.rabbitmq.com/docs/amqp
// RabbitMQ AMQP 1.0 .NET Example - High Availability Client. The example provides a guide-line
// to deal with high availability scenarios by monitoring connection and link states.
// It runs several scenarios in parallel, over the same connection, to verify that every feature
// survives a TCP connection restart (for example, by closing the connection from the management UI,
// with `rabbitmqctl close_all_connections`, or by restarting the broker):
//  - quorum queue (durable)
//  - classic exclusive queue
//  - classic auto-delete queue
//  - classic exclusive + auto-delete queue
//  - RPC with direct reply-to (requester/responder)
// Topology recovery is enabled, so the queues are re-declared after the connection is re-established.
// Press CTRL-C to stop: the queues are deleted and the connection is closed.
// Full path example: https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client/tree/main/docs/Examples/ReliableClient

using System.Globalization;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using Trace = Amqp.Trace;
using TraceLevel = Amqp.TraceLevel;

Trace.TraceLevel = TraceLevel.Information;
Trace.TraceListener = (l, f, a) => ConsoleEx.WriteTrace(l, f, a);

using CancellationTokenSource cts = new();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};
CancellationToken token = cts.Token;

// Delay between two messages of the same scenario. Increase it to reduce the load.
TimeSpan publishDelay = TimeSpan.FromMilliseconds(5);

Trace.WriteLine(TraceLevel.Information, "Starting");
const string containerId = "HA-Client-Connection";

// Topology recovery is needed by the exclusive and auto-delete queues:
// they are deleted by the broker when the connection is closed.
RecoveryConfiguration recoveryConfiguration = new();
recoveryConfiguration.Topology(true);

ConnectionSettings settings = ConnectionSettingsBuilder.Create()
    .ContainerId(containerId)
    .RecoveryConfiguration(recoveryConfiguration)
    .Build();

IEnvironment environment = AmqpEnvironment.Create(settings);
IConnection connection = await environment.CreateConnectionAsync();
connection.ChangeState += (sender, fromState, toState, e) =>
    ConsoleEx.WriteLifecycle("Connection", fromState, toState);
Trace.WriteLine(TraceLevel.Information, "Connected");

IManagement management = connection.Management();

List<QueueScenario> queueScenarios =
[
    new("quorum", management.Queue("ha-amqp10-quorum").Type(QueueType.QUORUM)),
    new("exclusive", management.Queue("ha-amqp10-exclusive").Type(QueueType.CLASSIC).Exclusive(true)),
    new("auto-delete", management.Queue("ha-amqp10-auto-delete").Type(QueueType.CLASSIC).AutoDelete(true)),
    new("exclusive+auto-delete",
        management.Queue("ha-amqp10-exclusive-auto-delete").Type(QueueType.CLASSIC).Exclusive(true).AutoDelete(true)),
];

foreach (QueueScenario s in queueScenarios)
{
    await s.StartAsync(connection);
}

RpcScenario rpc = new("rpc-direct-reply-to", management.Queue("ha-amqp10-rpc-requests").Type(QueueType.QUORUM));
await rpc.StartAsync(connection);

List<Scenario> all = [.. queueScenarios, rpc];

Task stats = Task.Run(async () =>
{
    while (!token.IsCancellationRequested)
    {
        foreach (Scenario s in all)
        {
            ConsoleEx.WriteStats(s.ToString());
        }

        try
        {
            await Task.Delay(TimeSpan.FromSeconds(1), token);
        }
        catch (OperationCanceledException)
        {
        }
    }
});

Trace.WriteLine(TraceLevel.Information, "Running. Restart the TCP connection to test recovery. CTRL-C to stop.");

await Task.WhenAll(all.Select(s => s.RunAsync(publishDelay, token)));
await stats;

ConsoleEx.WritePrompt("Stopping: deleting the queues and closing the connection.");
foreach (Scenario s in all)
{
    await s.StopAsync();
}

await connection.CloseAsync();
connection.Dispose();
await environment.CloseAsync();
Trace.WriteLine(TraceLevel.Information, "Closed");

file abstract class Scenario(string name)
{
    protected long _sent;
    protected long _confirmed;
    protected long _notConfirmed;
    protected long _failed;
    protected long _received;

    public string Name { get; } = name;

    public abstract Task StartAsync(IConnection connection);
    public abstract Task RunAsync(TimeSpan delay, CancellationToken token);
    public abstract Task StopAsync();

    public override string ToString() =>
        $"[{Name,-22}] Sent: {Interlocked.Read(ref _sent)}, Confirmed: {Interlocked.Read(ref _confirmed)}, " +
        $"NotConfirmed: {Interlocked.Read(ref _notConfirmed)}, Failed: {Interlocked.Read(ref _failed)}, " +
        $"Received: {Interlocked.Read(ref _received)}";

    protected static async Task TryAsync(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Exception e)
        {
            Trace.WriteLine(TraceLevel.Warning, $"Cleanup error: {e.Message}");
        }
    }
}

// Publisher + consumer on a queue with a specific configuration.
file sealed class QueueScenario(string name, IQueueSpecification queue) : Scenario(name)
{
    private readonly ManualResetEventSlim _canPublish = new(true);
    private IPublisher? _publisher;
    private IConsumer? _consumer;

    public override async Task StartAsync(IConnection connection)
    {
        await queue.DeleteAsync();
        await queue.DeclareAsync();

        _publisher = await connection.PublisherBuilder().Queue(queue.QueueName).BuildAsync();
        _publisher.ChangeState += (sender, fromState, toState, e) =>
        {
            ConsoleEx.WriteLifecycle($"{Name} Publisher", fromState, toState);
            if (toState == State.Open)
            {
                _canPublish.Set();
            }
            else
            {
                _canPublish.Reset();
            }
        };

        _consumer = await connection.ConsumerBuilder().Queue(queue.QueueName).InitialCredits(100)
            .MessageHandler((context, message) =>
            {
                Interlocked.Increment(ref _received);
                context.Accept();
                return Task.CompletedTask;
            }).BuildAndStartAsync();
        _consumer.ChangeState += (sender, fromState, toState, e) =>
            ConsoleEx.WriteLifecycle($"{Name} Consumer", fromState, toState);
    }

    public override async Task RunAsync(TimeSpan delay, CancellationToken token)
    {
        for (long i = 0; !token.IsCancellationRequested; i++)
        {
            try
            {
                // wait for the publisher to be open again after a reconnection
                _canPublish.Wait(TimeSpan.FromMinutes(1), token);
                Interlocked.Increment(ref _sent);
                PublishResult pr = await _publisher!.PublishAsync(new AmqpMessage($"Hello World_{i}"));
                Interlocked.Increment(ref pr.Outcome.State == OutcomeState.Accepted ? ref _confirmed : ref _notConfirmed);
                await Task.Delay(delay, token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception e)
            {
                Trace.WriteLine(TraceLevel.Error, $"[{Name}] Failed to publish message, {e.Message}");
                Interlocked.Increment(ref _failed);
                await Task.Delay(500, CancellationToken.None);
            }
        }
    }

    public override async Task StopAsync()
    {
        if (_publisher is not null)
        {
            await TryAsync(_publisher.CloseAsync);
            _publisher.Dispose();
        }

        if (_consumer is not null)
        {
            await TryAsync(_consumer.CloseAsync);
            _consumer.Dispose();
        }

        await TryAsync(queue.DeleteAsync);
    }
}

// Requester/Responder. The requester uses direct reply-to when the broker supports it:
// the reply consumer must be re-attached after the connection is restarted.
file sealed class RpcScenario(string name, IQueueSpecification requestQueue) : Scenario(name)
{
    private IRequester? _requester;
    private IResponder? _responder;

    public override async Task StartAsync(IConnection connection)
    {
        await requestQueue.DeleteAsync();
        await requestQueue.DeclareAsync();

        _responder = await connection.ResponderBuilder().RequestQueue(requestQueue.QueueName)
            .Handler((context, request) =>
            {
                Interlocked.Increment(ref _received);
                return Task.FromResult(context.Message($"pong_{request.BodyAsString()}"));
            }).BuildAsync();
        _responder.ChangeState += (sender, fromState, toState, e) =>
            ConsoleEx.WriteLifecycle($"{Name} Responder", fromState, toState);

        _requester = await connection.RequesterBuilder().RequestAddress().Queue(requestQueue.QueueName)
            .Requester().Timeout(TimeSpan.FromSeconds(5)).BuildAsync();
        _requester.ChangeState += (sender, fromState, toState, e) =>
            ConsoleEx.WriteLifecycle($"{Name} Requester", fromState, toState);

        Trace.WriteLine(TraceLevel.Information, $"[{Name}] reply-to queue: {_requester.GetReplyToQueue()}");
    }

    public override async Task RunAsync(TimeSpan delay, CancellationToken token)
    {
        for (long i = 0; !token.IsCancellationRequested; i++)
        {
            try
            {
                Interlocked.Increment(ref _sent);
                IMessage reply = await _requester!.PublishAsync(new AmqpMessage($"ping_{i}"), token);
                // a reply means the whole request/reply round trip worked
                Interlocked.Increment(ref reply.BodyAsString().StartsWith("pong_", StringComparison.Ordinal)
                    ? ref _confirmed
                    : ref _notConfirmed);
                await Task.Delay(delay, token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception e)
            {
                Trace.WriteLine(TraceLevel.Error, $"[{Name}] Request failed, {e.Message}");
                Interlocked.Increment(ref _failed);
                await Task.Delay(500, CancellationToken.None);
            }
        }
    }

    public override async Task StopAsync()
    {
        if (_requester is not null)
        {
            await TryAsync(_requester.CloseAsync);
            _requester.Dispose();
        }

        if (_responder is not null)
        {
            await TryAsync(_responder.CloseAsync);
            _responder.Dispose();
        }

        await TryAsync(requestQueue.DeleteAsync);
    }
}

file static class ConsoleEx
{
    private static readonly object s_consoleLock = new();

    public static void WriteTrace(TraceLevel level, string format, object[]? args)
    {
        string text = args is { Length: > 0 }
            ? string.Format(CultureInfo.InvariantCulture, format, args)
            : format;

        lock (s_consoleLock)
        {
            ConsoleColor previous = Console.ForegroundColor;
            Console.ForegroundColor = level switch
            {
                TraceLevel.Error => ConsoleColor.Red,
                TraceLevel.Warning => ConsoleColor.Yellow,
                TraceLevel.Information => ConsoleColor.DarkCyan,
                TraceLevel.Verbose => ConsoleColor.DarkGray,
                _ => ConsoleColor.Gray
            };
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] [{level}] - {text}");
            Console.ForegroundColor = previous;
        }
    }

    public static void WriteLifecycle(string label, State fromState, State toState)
    {
        lock (s_consoleLock)
        {
            ConsoleColor previous = Console.ForegroundColor;
            Console.ForegroundColor = ColorForState(toState);
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] [{label}] {fromState} → {toState}");
            Console.ForegroundColor = previous;
        }
    }

    public static void WriteStats(string line)
    {
        lock (s_consoleLock)
        {
            ConsoleColor previous = Console.ForegroundColor;
            Console.ForegroundColor = ConsoleColor.DarkCyan;
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] [stats] {line}");
            Console.ForegroundColor = previous;
        }
    }

    public static void WritePrompt(string message)
    {
        lock (s_consoleLock)
        {
            ConsoleColor previous = Console.ForegroundColor;
            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine(message);
            Console.ForegroundColor = previous;
        }
    }

    private static ConsoleColor ColorForState(State state) => state switch
    {
        State.Open => ConsoleColor.Green,
        State.Reconnecting => ConsoleColor.Yellow,
        State.Closing => ConsoleColor.DarkYellow,
        State.Closed => ConsoleColor.DarkGray,
        _ => ConsoleColor.Gray
    };
}
