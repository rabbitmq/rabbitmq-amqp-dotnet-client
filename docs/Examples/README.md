# RabbitMQ AMQP 1.0 .NET Client examples

This directory contains examples of how to use the RabbitMQ AMQP 1.0 .NET client.

- Getting Started with the Client [here](./GettingStarted/)
- RPC Server and Client [here](./Rpc/)
- How to write a reliable client [here](./ReliableClient/)
- Performance Test [here](./PerformanceTest/). You can tune some parameters in the `Program.cs` file.
- OpenTelemetry Integration [here](./OpenTelemetryIntegration/)
- OAuth2 Example [here](./OAuth2)
- Batch Disposition [here](./BatchDispositions)
- Quorum queue consumer timeout (`x-consumer-timeout`) [here](./ConsumerTimeout/)
- Stream Filter [here](./StreamFilter)
- AMQP 1.0 over WebSockets [here](./WebSockets) 
- Affinity node [here](./Affinity/)
- Single Active Consumer [here](./SingleActiveConsumer/)
- PreSettled Consumer [here](./Presettled/)
- Stream group id filtering [here](./GroupIdStreamFiltering/) 
- Quorum queue single active consumer notifications [here](./QQSingleActiveNotification/)
- Rejection reason (rejected-by queue name + reason, requires RabbitMQ 4.3+) [here](./RejectionReason/)
- Quorum queue delayed retry (requires RabbitMQ 4.3+) [here](./QQDelayedRetry/)
- Quorum queue delayed retry with back-off via DelayedRetry() and Requeue(...) (requires RabbitMQ 4.3+) [here](./QQDelayedRetryContext/)
- Delayed queue (`x-queue-type: delayed`, requires Tanzu RabbitMQ 4.x+) [here](./DelayedQueue/)
- Stream initial offset (`x-stream-initial-offset`, requires RabbitMQ 4.4+) [here](./StreamInitialOffset/)
- Consumer priority (`rabbitmq:priority`) [here](./ConsumerPriority/)
- Quorum queue delayed messages via `IMessage.DeliveryAfter(TimeSpan)` (`x-opt-delivery-time`) [here](./QQDeliveryAfter/)
- Quorum queue deferral tokens via `IContext.Defer(token, delay)` (`x-opt-deferral-token`, requires RabbitMQ 4.4+) [here](./QQDefer/)
