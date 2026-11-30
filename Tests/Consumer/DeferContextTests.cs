// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using Amqp;
using Amqp.Types;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using Xunit;
using AmqpError = Amqp.Framing.Error;

namespace Tests.Consumer;

/// <summary>
/// Unit tests (no broker needed) for IContext.Defer(...).
/// </summary>
public class DeferContextTests
{
    private sealed class FakeReceiverLink : IReceiverLink
    {
        public bool IsClosed { get; set; }
        public int Modified { get; private set; }
        public int Settled { get; private set; }
        public bool DeliveryFailed { get; private set; }
        public bool UndeliverableHere { get; private set; }
        public Fields? Annotations { get; private set; }

        public void Accept(Message message) => Settled++;
        public void Reject(Message message, AmqpError? error) => Settled++;
        public void Release(Message message) => Settled++;

        public void Modify(Message message, bool deliveryFailed, bool undeliverableHere, Fields messageAnnotations)
        {
            Modified++;
            Settled++;
            DeliveryFailed = deliveryFailed;
            UndeliverableHere = undeliverableHere;
            Annotations = messageAnnotations;
        }

        // The members below are not used by the tests.
        public AmqpError? Error => null;
        public string Name => "fake";
        public OnLinkStateProperties OnLinkStateProperties { get; set; } = null!;
        public event ClosedCallback? Closed { add { } remove { } }
        public void AddClosedCallback(ClosedCallback callback) { }
        public void Close() { }
        public void Close(TimeSpan timeout, AmqpError? error) { }
        public Task CloseAsync() => Task.CompletedTask;
        public Task CloseAsync(TimeSpan timeout, AmqpError? error) => Task.CompletedTask;
        public void Detach(AmqpError? error) { }
        public Task DetachAsync(AmqpError? error) => Task.CompletedTask;
        public void Start(int credit, MessageCallback? onMessage) { }
        public void SetCredit(int credit, bool autoRestore) { }
        public void SetCredit(int credit, CreditMode flowMode, int restoreThreshold) { }
        public Message? Receive() => null;
        public Message? Receive(TimeSpan timeout) => null;
        public Task<Message?> ReceiveAsync() => Task.FromResult<Message?>(null);
        public Task<Message?> ReceiveAsync(TimeSpan timeout) => Task.FromResult<Message?>(null);
    }

    private static (DeliveryContext Context, FakeReceiverLink Link) Create(bool supported = true)
    {
        FakeReceiverLink link = new();
        DeliveryContext ctx = new(link, new Message("body"), new UnsettledMessageCounter(), null, supported);
        return (ctx, link);
    }

    [Fact]
    public void DeferWithDelayShouldSendModifiedWithTokenAndDeliveryTime()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        long before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        ctx.Defer("my-token", TimeSpan.FromSeconds(30));

        long after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.Equal(1, link.Modified);
        Assert.False(link.DeliveryFailed);
        Assert.False(link.UndeliverableHere);
        Assert.NotNull(link.Annotations);
        Assert.Equal("my-token", link.Annotations![new Symbol("x-opt-deferral-token")]);
        long deliveryTime = (long)link.Annotations[new Symbol("x-opt-delivery-time")];
        // the timestamp is rounded up to the next millisecond, so allow +1
        Assert.InRange(deliveryTime, before + 30_000, after + 30_000 + 1);
    }

    [Fact]
    public void DeferWithInstantShouldSendTheExactDeliveryTime()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        DateTimeOffset when = DateTimeOffset.UtcNow.AddMinutes(5);

        ctx.Defer("my-token", when);

        Assert.Equal(1, link.Modified);
        // rounded up to the next millisecond when `when` has sub-millisecond precision
        long expected = when.ToUnixTimeMilliseconds() + (when.UtcTicks % TimeSpan.TicksPerMillisecond != 0 ? 1 : 0);
        Assert.Equal(expected, (long)link.Annotations![new Symbol("x-opt-delivery-time")]);
        Assert.Equal("my-token", link.Annotations[new Symbol("x-opt-deferral-token")]);
    }

    [Fact]
    public void DeferShouldNeverSendADeliveryTimeNotAfterNow()
    {
        // sub-millisecond delay: truncation would send the current millisecond
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        long before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        ctx.Defer("t", TimeSpan.FromTicks(1));
        Assert.True((long)link.Annotations![new Symbol("x-opt-delivery-time")] > before);

        // absolute time a fraction of a millisecond ahead of a whole millisecond boundary
        (DeliveryContext ctx2, FakeReceiverLink link2) = Create();
        DateTimeOffset when = DateTimeOffset.FromUnixTimeMilliseconds(
            DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds()).AddTicks(1);
        ctx2.Defer("t", when);
        Assert.Equal(when.ToUnixTimeMilliseconds() + 1, (long)link2.Annotations![new Symbol("x-opt-delivery-time")]);
    }

    [Fact]
    public void DeferAcceptsTokenOfExactlyMaxBytes()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        ctx.Defer(new string('a', 256), TimeSpan.FromSeconds(10));
        Assert.Equal(1, link.Modified);
    }

    [Fact]
    public void DeferShouldFailWhenBrokerIsOlderThan44AndNotSettle()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create(supported: false);

        Assert.Throws<NotSupportedException>(() => ctx.Defer("t", TimeSpan.FromSeconds(10)));
        Assert.Throws<NotSupportedException>(() => ctx.Defer("t", DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.Equal(0, link.Settled);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void DeferShouldRejectNullOrEmptyToken(string? token)
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();

        Assert.Throws<ArgumentException>(() => ctx.Defer(token!, TimeSpan.FromSeconds(10)));
        Assert.Throws<ArgumentException>(() => ctx.Defer(token!, DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.Equal(0, link.Settled);
    }

    [Fact]
    public void DeferShouldRejectTokenLongerThan256Utf8Bytes()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        string ascii = new('a', 257);
        // 129 two-byte characters = 258 bytes, but only 129 chars: bytes, not chars, are limited
        string multiByte = new('é', 129);
        Assert.Equal(258, Encoding.UTF8.GetByteCount(multiByte));

        Assert.Throws<ArgumentException>(() => ctx.Defer(ascii, TimeSpan.FromSeconds(10)));
        Assert.Throws<ArgumentException>(() => ctx.Defer(multiByte, TimeSpan.FromSeconds(10)));
        Assert.Throws<ArgumentException>(() => ctx.Defer(multiByte, DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.Equal(0, link.Settled);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1000)]
    public void DeferShouldRejectNonPositiveDelay(int milliseconds)
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();

        Assert.Throws<ArgumentOutOfRangeException>(() => ctx.Defer("t", TimeSpan.FromMilliseconds(milliseconds)));
        Assert.Equal(0, link.Settled);
    }

    [Fact]
    public void DeferShouldRejectDeliveryTimeNotInTheFuture()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();

        Assert.Throws<ArgumentOutOfRangeException>(() => ctx.Defer("t", DateTimeOffset.UtcNow.AddSeconds(-1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => ctx.Defer("t", DateTimeOffset.UtcNow));
        Assert.Equal(0, link.Settled);
    }

    [Fact]
    public void InvalidDeferShouldLeaveTheMessageSettleable()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();

        Assert.Throws<ArgumentException>(() => ctx.Defer("", TimeSpan.FromSeconds(10)));
        // the message is still usable: a valid defer afterwards works
        ctx.Defer("ok", TimeSpan.FromSeconds(10));
        Assert.Equal(1, link.Modified);
    }

    [Fact]
    public void DeferShouldFailWhenLinkIsClosed()
    {
        (DeliveryContext ctx, FakeReceiverLink link) = Create();
        link.IsClosed = true;

        Assert.Throws<ConsumerException>(() => ctx.Defer("t", TimeSpan.FromSeconds(10)));
        Assert.Equal(0, link.Settled);
    }

    [Fact]
    public void PreSettledContextShouldNotAllowDefer()
    {
        PreSettledDeliveryContext ctx = new();
        Assert.Throws<InvalidOperationException>(() => ctx.Defer("t", TimeSpan.FromSeconds(10)));
        Assert.Throws<InvalidOperationException>(() => ctx.Defer("t", DateTimeOffset.UtcNow.AddMinutes(1)));
    }

    [Fact]
    public void BatchDeferShouldDeferEveryContextAndClearTheBatch()
    {
        FakeReceiverLink link = new();
        BatchDeliveryContext batch = new();
        for (int i = 0; i < 3; i++)
        {
            batch.Add(new DeliveryContext(link, new Message($"m{i}"), new UnsettledMessageCounter(), null, true));
        }

        batch.Defer("batch-token", TimeSpan.FromSeconds(10));

        Assert.Equal(3, link.Modified);
        Assert.Equal(0, batch.Count());
    }
}
