<div align="center">

# 🐇 RabbitMQ AMQP 1.0 .NET Client

**A modern .NET client for RabbitMQ 4.x, built on native AMQP 1.0.**

[![NuGet](https://img.shields.io/nuget/v/RabbitMQ.AMQP.Client?logo=nuget&label=NuGet)](https://www.nuget.org/packages/RabbitMQ.AMQP.Client/)
[![Downloads](https://img.shields.io/nuget/dt/RabbitMQ.AMQP.Client?logo=nuget&label=Downloads)](https://www.nuget.org/packages/RabbitMQ.AMQP.Client/)
[![Build](https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client/actions/workflows/trigger_build-and-test.yaml/badge.svg)](https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client/actions/workflows/trigger_build-and-test.yaml)
[![API Docs](https://img.shields.io/badge/API-docs-blue)](https://rabbitmq.github.io/rabbitmq-amqp-dotnet-client/api/RabbitMQ.AMQP.Client.html)
[![License](https://img.shields.io/badge/license-Apache%202.0%20%2F%20MPL%202.0-green)](./LICENSE)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4.x-FF6600?logo=rabbitmq&logoColor=white)](https://www.rabbitmq.com/)

</div>

---

## ✨ Features

- 📤 **Publishing** — publishers with confirmations, anonymous publishers, and message outcomes
- 📥 **Consuming** — explicit or pre-settled consumers, batch dispositions, pause/unpause, consumer priority
- 🌊 **Streams** — offsets, Bloom filters, group-id filtering, and SQL filter expressions (RabbitMQ 4.2+)
- 🔁 **RPC** — `Requester` / `Responder` and Direct Reply-To
- 🏗️ **Topology management** — declare and delete queues, exchanges and bindings
- 🛡️ **Resilience** — automatic connection recovery with back-off and topology replay
- 🎯 **Node affinity** — publish to the queue leader, consume from a follower
- 🔐 **Security** — TLS, SASL, OAuth2/JWT, and AMQP over WebSocket
- 📈 **Observability** — OpenTelemetry-compatible metrics

## 🚀 Quick Start

```bash
dotnet add package RabbitMQ.AMQP.Client
```

```csharp
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;

IEnvironment environment = AmqpEnvironment.Create(ConnectionSettingsBuilder.Create().Build());
IConnection connection = await environment.CreateConnectionAsync();

IManagement management = connection.Management();
await management.Queue("my-queue").Type(QueueType.QUORUM).DeclareAsync();

IPublisher publisher = await connection.PublisherBuilder().Queue("my-queue").BuildAsync();
await publisher.PublishAsync(new AmqpMessage("Hello, AMQP 1.0!"));

IConsumer consumer = await connection.ConsumerBuilder()
    .Queue("my-queue")
    .MessageHandler((context, message) =>
    {
        Console.WriteLine($"Received: {message.BodyAsString()}");
        context.Accept();
        return Task.CompletedTask;
    })
    .BuildAndStartAsync();

await environment.CloseAsync();
```

See the [Getting Started](./docs/Examples/GettingStarted) example for a complete, runnable version.

## 📚 Examples

All examples live in [docs/Examples](./docs/Examples).

| Topic | Example |
|-------|---------|
| First steps | [GettingStarted](./docs/Examples/GettingStarted) |
| Reliable publisher/consumer | [ReliableClient](./docs/Examples/ReliableClient) |
| RPC (Requester/Responder) | [Rpc](./docs/Examples/Rpc) |
| Batch dispositions | [BatchDispositions](./docs/Examples/BatchDispositions) |
| Pre-settled consumers | [Presettled](./docs/Examples/Presettled) |
| Stream filtering | [StreamFilter](./docs/Examples/StreamFilter), [GroupIdStreamFiltering](./docs/Examples/GroupIdStreamFiltering) |
| Stream initial offset (4.4+) | [StreamInitialOffset](./docs/Examples/StreamInitialOffset) |
| Single active consumer | [SingleActiveConsumer](./docs/Examples/SingleActiveConsumer), [QQSingleActiveNotification](./docs/Examples/QQSingleActiveNotification) |
| Consumer priority / timeout | [ConsumerPriority](./docs/Examples/ConsumerPriority), [ConsumerTimeout](./docs/Examples/ConsumerTimeout) |
| Quorum queue delayed retry (4.3+) | [QQDelayedRetry](./docs/Examples/QQDelayedRetry), [QQDelayedRetryContext](./docs/Examples/QQDelayedRetryContext) |
| Delayed delivery | [QQDeliveryAfter](./docs/Examples/QQDeliveryAfter) |
| Defer a message (4.4+) | [QQDefer](./docs/Examples/QQDefer) |
| Rejection reason (4.3+) | [RejectionReason](./docs/Examples/RejectionReason) |
| Node affinity | [Affinity](./docs/Examples/Affinity) |
| OAuth2 | [OAuth2](./docs/Examples/OAuth2) |
| WebSocket | [WebSockets](./docs/Examples/WebSockets) |
| OpenTelemetry metrics | [OpenTelemetryIntegration](./docs/Examples/OpenTelemetryIntegration) |
| Performance test | [PerformanceTest](./docs/Examples/PerformanceTest) |

## 📖 Documentation

- [Client Guide](https://www.rabbitmq.com/client-libraries/amqp-client-libraries)
- [API Reference](https://rabbitmq.github.io/rabbitmq-amqp-dotnet-client/api/RabbitMQ.AMQP.Client.html)
- [Changelog](./CHANGELOG.md)

## 🔨 Build from Source

The tests need a running RabbitMQ broker. The Makefile targets start one with Docker (tested on Ubuntu 22).

```bash
# Single node
make rabbitmq-server-start

# Or a three-node cluster (covers more features)
make rabbitmq-cluster-start

# Run the tests
make test
```

## 🏢 Tanzu RabbitMQ

Some features need [Tanzu RabbitMQ](https://techdocs.broadcom.com/us/en/vmware-tanzu/data-solutions/tanzu-rabbitmq-oci/4-2/tanzu-rabbitmq/index.html): AMQP 1.0 over WebSocket, JMS support, and delayed queues (see the [DelayedQueue](./docs/Examples/DelayedQueue) example).

## 📄 License

Dual-licensed under the [Apache License 2.0](./LICENSE-APACHE2) and the [Mozilla Public License 2.0](./LICENSE-MPL-RabbitMQ). See [LICENSE](./LICENSE).
