# Command bus (eventmint-cqrs)

## Overview

`CommandBus` dispatches a command instance to exactly one `CommandHandler` registered for its type and returns the handler's result as `Any?`. Handlers with no meaningful result return `Unit`; callers that don't need the result ignore the return value. Interceptors can implement cross-cutting concerns (auth, logging, validation, metrics) but do not replace or produce command results.

```kotlin
val bus = buildCommandBus {
    on<CreateOrderCommand>(CommandHandler { _, cmd ->
        val order = orders.create(cmd)
        OrderCreatedResult(orderId = order.id, version = order.version)
    })
}

val result = bus.dispatch(ctx, CreateOrderCommand("o-1")) as OrderCreatedResult
bus.dispatch(ctx, NotifyCustomerCommand("cust-1", "shipped"))
```

## Registration

Use `buildCommandBus` to register handlers and optional per-command or global `CommandInterceptor` instances. Duplicate command type registration fails fast with `DuplicateCommandRegistrationException`.

Result-returning method references are registered with `on<C>(CommandHandler { ctx, cmd -> service.method(ctx, cmd) })`. Unit-returning method references work with `handle(::method)`.

## Interceptors

`CommandInterceptor` is an execution decorator for cross-cutting concerns: logging, tracing, metrics, authorization, validation guards, retries, and context enrichment. Interceptors are not command handlers and do not produce or replace successful command results. Results always come from the terminal handler.

An interceptor must do exactly one of the following:

1. Continue — call `next(context, command)` exactly once, optionally with an enriched context.
2. Abort — throw an exception without calling `next`.

Returning normally without calling `next` is a contract violation and the framework fails fast with `IllegalStateException`.

`CommandInterceptorSupport.onError` is for observation, logging, cleanup, and exception translation. A normal return does not suppress the original exception.

## Command markers

Model commands with `CreateCommand` and/or `UpdateCommand` when you want explicit intent in the type system. These markers do not embed an aggregate id.

## `CommandContext`

Caller-supplied context (correlation, causation, auth, metadata) travels with dispatch. `CommandContext.metadata` is `MutableMetadata` for runtime request data. Setup values stay on `Config`.

Aggregate writes in `eventmint-cqrs-es` use `AggregateHandler.create` / `update` blocks. That module does not add an aggregate command bus.

## See also

- [Architecture](architecture.md)
- [Design principles](design-principles.md)
- [Extensibility](extensibility.md)
- [eventmint-cqrs-es: commands and models](../../eventmint-cqrs-es/docs/commands-and-models.md)
