# Event bus

`EventBus` publishes and consumes messages that cross a process boundary.

- `PublishOptions` and `ConsumeOptions` are empty markers. Broker modules define concrete types.
- `NoPublishOptions` and `NoConsumeOptions` are the defaults.
- Applications construct `DefaultEventBus` with an explicit publisher and consumer.
- Routing destinations are `String?`.

This is distinct from in-process `EventDispatcher` and from CQRS projectors.
