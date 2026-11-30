// This source code is dual-licensed under the Apache License, version 2.0,
// and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2024 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

namespace RabbitMQ.AMQP.Client
{
    public class FeatureFlags
    {

        /// <summary>
        /// Check if filter feature is enabled.
        /// Filter feature is available in RabbitMQ 4.1 and later.
        /// </summary>
        public bool IsFilterFeatureEnabled { get; internal set; } = false;

        /// <summary>
        /// Check if Sql feature is enabled.
        /// Sql feature is available in RabbitMQ 4.2 and later.
        /// </summary>
        public bool IsSqlFeatureEnabled { get; internal set; } = false;
        /// <summary>
        /// Check if the client is compatible with the broker version.
        /// The client requires RabbitMQ 4.0 or later to be compatible.
        /// </summary>
        public bool IsBrokerCompatible { get; internal set; } = false;

        /// <summary>
        /// Check if Direct Reply-To is supported.
        /// Direct Reply-To is available in RabbitMQ 4.2 and later.
        /// see: https://www.rabbitmq.com/docs/direct-reply-to
        /// </summary>
        public bool IsDirectReplyToSupported { get; internal set; } = false;

        /// <summary>
        /// When <c>true</c>, the broker is expected to expose quorum single-active-consumer state on AMQP 1.0 FLOW
        /// link-state properties (<c>rabbitmq:active</c>). Requires RabbitMQ 4.3 or later.
        /// </summary>
        public bool IsQuorumSingleActiveConsumerFlowStateEnabled { get; internal set; } = false;

        /// <summary>
        ///  https://www.rabbitmq.com/blog/2026/04/23/rabbitmq-4.3-release#consumer-timeouts
        /// </summary>
        public bool IsConsumerTimeoutSupported { get; internal set; } = false;
        public bool Is43OrMore { get; internal set; } = false;

        /// <summary>
        /// Check if the broker is RabbitMQ 4.4 or later.
        /// </summary>
        public bool Is44OrMore { get; internal set; } = false;

        /// <summary>
        /// Check if the stream initial offset (<c>x-stream-initial-offset</c>) is supported.
        /// Available in RabbitMQ 4.4 and later.
        /// </summary>
        public bool IsStreamInitialOffsetSupported { get; internal set; } = false;

        /// <summary>
        /// Check if deferral tokens (<c>x-opt-deferral-token</c>, <see cref="IContext.Defer(string, System.TimeSpan)"/>) are supported.
        /// Available in RabbitMQ 4.4 and later, on quorum queues.
        /// </summary>
        public bool IsDeferralTokenSupported { get; internal set; } = false;

        public void Validate()
        {
            if (!IsBrokerCompatible)
            {
                throw new ConnectionException("Client not compatible with the broker version. " +
                                              "The client requires RabbitMQ 4.0 or later.");
            }
        }
    }
}
