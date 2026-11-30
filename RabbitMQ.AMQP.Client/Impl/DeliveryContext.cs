// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Generic;
using System.Threading;
using Amqp;
using Amqp.Types;

namespace RabbitMQ.AMQP.Client.Impl
{
    internal class DeliveryContext : IContext
    {
        private readonly IReceiverLink _link;
        private readonly Message _message;
        private readonly UnsettledMessageCounter _unsettledMessageCounter;
        private readonly IMetricsReporter? _metricsReporter;
        private readonly bool _deferralSupported;

        public DeliveryContext(IReceiverLink link, Message message, UnsettledMessageCounter unsettledMessageCounter,
            IMetricsReporter? metricsReporter, bool deferralSupported = false)
        {
            _deferralSupported = deferralSupported;
            _link = link;
            _message = message;
            _unsettledMessageCounter = unsettledMessageCounter;
            _metricsReporter = metricsReporter;
        }

        /// <summary>
        /// <para>Accept the message (AMQP 1.0 <c>accepted</c> outcome).</para>
        /// <para>This means the message has been processed and the broker can delete it.</para>
        /// </summary>
        public void Accept()
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }

                _link.Accept(_message);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.ACCEPTED);
            }
            finally
            {
                _message.Dispose();
            }
        }

        ///<summary>
        /// <para>Discard the message (AMQP 1.0 <c>rejected</c> outcome).</para>
        /// <para>
        ///   This means the message cannot be processed because it is invalid, the broker can
        ///   drop it or dead-letter it if it is configured.
        /// </para>
        ///</summary>
        public void Discard()
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }

                _link.Reject(_message);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.DISCARDED);
            }
            finally
            {
                _message.Dispose();
            }
        }

        public void Discard(Dictionary<string, object> annotations)
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }

                Utils.ValidateMessageAnnotations(annotations);

                Fields messageAnnotations = new();
                foreach (KeyValuePair<string, object> kvp in annotations)
                {
                    messageAnnotations.Add(new Symbol(kvp.Key), kvp.Value);
                }

                _link.Modify(_message, true, true, messageAnnotations);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.DISCARDED);
            }
            finally
            {
                _message.Dispose();
            }
        }

        public void Requeue()
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }

                _link.Release(_message);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.REQUEUED);
            }
            finally
            {
                _message.Dispose();
            }
        }

        public void Requeue(Dictionary<string, object> annotations, bool deliveryFailed = false)
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }

                Utils.ValidateMessageAnnotations(annotations);

                Fields messageAnnotations = new();
                foreach (var kvp in annotations)
                {
                    messageAnnotations.Add(new Symbol(kvp.Key), kvp.Value);
                }

                _link.Modify(_message, deliveryFailed, false, messageAnnotations);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.REQUEUED);
            }
            finally
            {
                _message.Dispose();
            }
        }

        public void DelayedRetry(TimeSpan delay, bool deliveryFailed = false)
        {
            long deliveryTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + (long)delay.TotalMilliseconds;
            Dictionary<string, object> annotations = new() { ["x-opt-delivery-time"] = deliveryTimeMs };
            Requeue(annotations, deliveryFailed);
        }

        public void Defer(string deferralToken, TimeSpan delay)
        {
            Requeue(Utils.BuildDeferralAnnotations(_deferralSupported, deferralToken, delay, null));
        }

        public void Defer(string deferralToken, DateTimeOffset deliveryTime)
        {
            Requeue(Utils.BuildDeferralAnnotations(_deferralSupported, deferralToken, null, deliveryTime));
        }

        public IBatchContext Batch()
        {
            return _link.IsClosed ? throw new ConsumerException("Link is closed") : new BatchDeliveryContext();
        }
    }

    ///<summary>
    /// BatchDeliveryContext is a client side helper class that allows
    /// accumulating multiple message contexts and settling them at once.
    /// It is thread-safe and can be used from multiple threads.
    /// </summary>
    public class BatchDeliveryContext : IBatchContext
    {
        private readonly List<IContext> _contexts = new();
        private readonly SemaphoreSlim _semaphore = new(1, 1);

        ///<summary>
        /// Accept all messages in the batch context (AMQP 1.0 <c>accepted</c> outcome).
        /// Contexts are cleared after the operation.
        /// </summary>
        public void Accept()
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Accept();
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Discard all messages in the batch context (AMQP 1.0 <c>rejected</c> outcome).
        /// Contexts are cleared after the operation.
        /// </summary>
        public void Discard()
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Discard();
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Discard all messages in the batch context with annotations
        /// Contexts are cleared after the operation.
        /// </summary>
        public void Discard(Dictionary<string, object> annotations)
        {
            _semaphore.Wait();
            try
            {
                Utils.ValidateMessageAnnotations(annotations);

                foreach (var context in _contexts)
                {
                    context.Discard(annotations);
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Requeue all messages in the batch context (AMQP 1.0 <c>released</c> outcome).
        /// Contexts are cleared after the operation.
        /// </summary>
        public void Requeue()
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Requeue();
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Requeue all messages in the batch context with annotations
        /// Contexts are cleared after the operation.
        /// </summary>
        public void Requeue(Dictionary<string, object> annotations, bool deliveryFailed = false)
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Requeue(annotations, deliveryFailed);
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Requeue all messages in the batch context with an explicit per-message delivery delay.
        /// Contexts are cleared after the operation.
        /// </summary>
        public void DelayedRetry(TimeSpan delay, bool deliveryFailed = false)
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.DelayedRetry(delay, deliveryFailed);
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Defer all messages in the batch context under the same deferral token, with the same delay.
        /// Contexts are cleared after the operation.
        ///</summary>
        public void Defer(string deferralToken, TimeSpan delay)
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Defer(deferralToken, delay);
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        ///<summary>
        /// Defer all messages in the batch context under the same deferral token, at the same delivery time.
        /// Contexts are cleared after the operation.
        ///</summary>
        public void Defer(string deferralToken, DateTimeOffset deliveryTime)
        {
            _semaphore.Wait();
            try
            {
                foreach (var context in _contexts)
                {
                    context.Defer(deferralToken, deliveryTime);
                }

                _contexts.Clear();
            }
            finally
            {
                _semaphore.Release();
            }
        }

        public IBatchContext Batch() => this;

        ///<summary>
        ///  Add a message context to the batch context.
        /// </summary>
        public void Add(IContext context)
        {
            _contexts.Add(context);
        }

        ///<summary>
        /// Returns the number of message contexts in the batch context.
        /// </summary>
        public int Count() => _contexts.Count;
    }

    public class PreSettledDeliveryContext : IContext
    {
        // Accept is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Accept()
        {
            throw new InvalidOperationException("Cannot accept a pre-settled delivery context.");
        }

        // Discard is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Discard()
        {
            throw new InvalidOperationException("Cannot discard a pre-settled delivery context.");
        }

        // Discard with annotations is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Discard(Dictionary<string, object> annotations)
        {
            throw new InvalidOperationException("Cannot discard a pre-settled delivery context.");
        }

        // Requeue is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Requeue()
        {
            throw new InvalidOperationException("Cannot requeue a pre-settled delivery context.");
        }

        // Requeue with annotations is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Requeue(Dictionary<string, object> annotations, bool deliveryFailed = false)
        {
            throw new InvalidOperationException("Cannot requeue a pre-settled delivery context.");
        }

        // DelayRetry is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void DelayedRetry(TimeSpan delay, bool deliveryFailed = false)
        {
            throw new InvalidOperationException("Cannot delayed-retry a pre-settled delivery context.");
        }

        // Defer is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public void Defer(string deferralToken, TimeSpan delay)
        {
            throw new InvalidOperationException("Cannot defer a pre-settled delivery context.");
        }

        public void Defer(string deferralToken, DateTimeOffset deliveryTime)
        {
            throw new InvalidOperationException("Cannot defer a pre-settled delivery context.");
        }

        // Batch is not allowed on a pre-settled delivery context, as the message has already been settled by the broker.
        public IBatchContext Batch()
        {
            throw new InvalidOperationException("Cannot create a batch context from a pre-settled delivery context.");
        }
    }

    internal class TimeoutDeliveryContext : IContext
    {
        private readonly IReceiverLink _link;
        private readonly Message _message;
        private readonly UnsettledMessageCounter _unsettledMessageCounter;
        private readonly IMetricsReporter? _metricsReporter;
        public TimeoutDeliveryContext(IReceiverLink link, Message message, UnsettledMessageCounter unsettledMessageCounter,
            IMetricsReporter? metricsReporter)
        {
            _link = link;
            _message = message;
            _unsettledMessageCounter = unsettledMessageCounter;
            _metricsReporter = metricsReporter;
        }

        /// <summary>
        /// <para>Accept the message (AMQP 1.0 <c>accepted</c> outcome).</para>
        /// <para>In this case unlock the consumer form the timeout state</para>
        /// </summary>
        public void Accept()
        {
            try
            {
                if (_link.IsClosed)
                {
                    throw new ConsumerException("Link is closed");
                }
                _link.Accept(_message);
                _unsettledMessageCounter.Decrement();
                _metricsReporter?.ConsumeDisposition(IMetricsReporter.ConsumeDispositionValue.UNLOCK);
            }
            finally
            {
                _message.Dispose();
            }
        }

        public void Discard() => throw new InvalidOperationException("Cannot discard a timed out delivery context. Only Accept is valid value");

        public void Discard(Dictionary<string, object> annotations) => throw new InvalidOperationException("Cannot discard a timed out delivery context. Only Accept is valid value");

        public void Requeue() => throw new InvalidOperationException("Cannot requeue a timed out delivery context. Only Accept is valid value");

        public void Requeue(Dictionary<string, object> annotations, bool deliveryFailed = false) => throw new InvalidOperationException("Cannot requeue a timed out delivery context. Only Accept is valid value");

        public void DelayedRetry(TimeSpan delay, bool deliveryFailed = false) => throw new InvalidOperationException("Cannot delayed-retry a timed out delivery context. Only Accept is valid value");

        public void Defer(string deferralToken, TimeSpan delay) => throw new InvalidOperationException("Cannot defer a timed out delivery context. Only Accept is valid value");

        public void Defer(string deferralToken, DateTimeOffset deliveryTime) => throw new InvalidOperationException("Cannot defer a timed out delivery context. Only Accept is valid value");

        public IBatchContext Batch() => throw new InvalidOperationException("Cannot create a batch context from a timed out delivery context.");
    }

    public static class AnnotationsHelper
    {
        public static Dictionary<string, object> Empty()
        {
            return new Dictionary<string, object>();
        }
    }
}
