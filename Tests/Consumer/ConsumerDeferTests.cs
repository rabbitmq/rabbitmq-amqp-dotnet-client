// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using Xunit;
using Xunit.Abstractions;

namespace Tests.Consumer;

/// <summary>
/// Integration tests for IContext.Defer(...) (deferral tokens, quorum queues, RabbitMQ 4.4+).
/// </summary>
public class ConsumerDeferTests(ITestOutputHelper testOutputHelper) : IntegrationTest(testOutputHelper)
{
    private const string TokenAnnotation = "x-opt-deferral-token";

    private async Task<IQueueSpecification> DeclareQuorumQueueAsync()
    {
        Assert.NotNull(_management);
        IQueueSpecification spec = _management.Queue(_queueName).Type(QueueType.QUORUM);
        await spec.DeclareAsync();
        return spec;
    }

    private async Task DeferAndWaitForRedeliveryAsync(Action<IContext> defer, TimeSpan minimumElapsed)
    {
        Assert.NotNull(_featureFlags);
        Skip.IfNot(_featureFlags is { Is44OrMore: true }, "At least RabbitMQ 4.4.0 required");
        Assert.NotNull(_connection);

        IQueueSpecification spec = await DeclareQuorumQueueAsync();

        int deliveries = 0;
        Stopwatch stopwatch = new();
        TaskCompletionSource<bool> tcs = CreateTaskCompletionSource();
        List<IMessage> received = [];

        IConsumer consumer = await _connection.ConsumerBuilder()
            .Queue(spec)
            .MessageHandler((context, message) =>
            {
                try
                {
                    received.Add(message);
                    if (Interlocked.Increment(ref deliveries) == 1)
                    {
                        stopwatch.Start();
                        defer(context);
                    }
                    else
                    {
                        stopwatch.Stop();
                        context.Accept();
                        tcs.SetResult(true);
                    }
                }
                catch (Exception ex)
                {
                    tcs.SetException(ex);
                }

                return Task.CompletedTask;
            })
            .BuildAndStartAsync();

        IPublisher publisher = await _connection.PublisherBuilder().Queue(spec).BuildAsync();
        await publisher.PublishAsync(new AmqpMessage("defer-test"));

        await WhenTcsCompletes(tcs);

        Assert.Equal(2, received.Count);
        Assert.Equal("my-token", received[1].Annotation(TokenAnnotation));
        // some tolerance: the broker clock and the client clock can differ slightly
        Assert.True(stopwatch.Elapsed >= minimumElapsed - TimeSpan.FromMilliseconds(500),
            $"redelivered after {stopwatch.Elapsed}, expected at least {minimumElapsed}");

        await WaitUntilQueueMessageCount(spec, 0);
        await consumer.CloseAsync();
        consumer.Dispose();
        await publisher.CloseAsync();
        publisher.Dispose();
    }

    [SkippableFact]
    public Task DeferWithDelayShouldRedeliverAfterTheDelayWithTheToken()
    {
        TimeSpan delay = TimeSpan.FromSeconds(2);
        return DeferAndWaitForRedeliveryAsync(ctx => ctx.Defer("my-token", delay), delay);
    }

    [SkippableFact]
    public Task DeferWithDeliveryTimeShouldRedeliverAtThatTimeWithTheToken()
    {
        TimeSpan delay = TimeSpan.FromSeconds(2);
        return DeferAndWaitForRedeliveryAsync(
            ctx => ctx.Defer("my-token", DateTimeOffset.UtcNow.Add(delay)), delay);
    }

    [SkippableFact]
    public async Task InvalidDeferArgumentsShouldThrowAndLeaveTheMessageSettleable()
    {
        Assert.NotNull(_featureFlags);
        Skip.IfNot(_featureFlags is { Is44OrMore: true }, "At least RabbitMQ 4.4.0 required");
        Assert.NotNull(_connection);

        IQueueSpecification spec = await DeclareQuorumQueueAsync();

        TaskCompletionSource<bool> tcs = CreateTaskCompletionSource();
        IConsumer consumer = await _connection.ConsumerBuilder()
            .Queue(spec)
            .MessageHandler((context, _) =>
            {
                try
                {
                    Assert.Throws<ArgumentException>(() => context.Defer("", TimeSpan.FromSeconds(1)));
                    Assert.Throws<ArgumentException>(() => context.Defer(new string('a', 257), TimeSpan.FromSeconds(1)));
                    Assert.Throws<ArgumentOutOfRangeException>(() => context.Defer("t", TimeSpan.Zero));
                    Assert.Throws<ArgumentOutOfRangeException>(() =>
                        context.Defer("t", DateTimeOffset.UtcNow.AddSeconds(-5)));
                    // nothing was settled by the failed calls, so the message can still be accepted
                    context.Accept();
                    tcs.SetResult(true);
                }
                catch (Exception ex)
                {
                    tcs.SetException(ex);
                }

                return Task.CompletedTask;
            })
            .BuildAndStartAsync();

        IPublisher publisher = await _connection.PublisherBuilder().Queue(spec).BuildAsync();
        await publisher.PublishAsync(new AmqpMessage("defer-invalid-test"));

        await WhenTcsCompletes(tcs);
        await WaitUntilQueueMessageCount(spec, 0);

        await consumer.CloseAsync();
        consumer.Dispose();
        await publisher.CloseAsync();
        publisher.Dispose();
    }

    [SkippableFact]
    public async Task DeferShouldBeRejectedOnBrokersOlderThan44()
    {
        Assert.NotNull(_featureFlags);
        Skip.If(_featureFlags is { Is44OrMore: true }, "Only meaningful on RabbitMQ older than 4.4.0");
        Assert.NotNull(_connection);

        IQueueSpecification spec = await DeclareQuorumQueueAsync();

        TaskCompletionSource<bool> tcs = CreateTaskCompletionSource();
        IConsumer consumer = await _connection.ConsumerBuilder()
            .Queue(spec)
            .MessageHandler((context, _) =>
            {
                try
                {
                    Assert.Throws<NotSupportedException>(() => context.Defer("t", TimeSpan.FromSeconds(1)));
                    context.Accept();
                    tcs.SetResult(true);
                }
                catch (Exception ex)
                {
                    tcs.SetException(ex);
                }

                return Task.CompletedTask;
            })
            .BuildAndStartAsync();

        IPublisher publisher = await _connection.PublisherBuilder().Queue(spec).BuildAsync();
        await publisher.PublishAsync(new AmqpMessage("defer-unsupported-test"));

        await WhenTcsCompletes(tcs);
        await consumer.CloseAsync();
        consumer.Dispose();
        await publisher.CloseAsync();
        publisher.Dispose();
    }
}
