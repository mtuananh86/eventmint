# Retry (eventmint-core)

## Package

The public retry API lives under **`io.eventmint.core.retry`**.

Core types:

- `RetryExecutor` — stateless execution engine with `execute(spec, block)` for blocking work and `executeAsync(spec, block)` for suspend work
- `RetrySpec` — the complete retry configuration for one execution
- `RetryAttempt` — 1-based metadata about the failed execution currently being evaluated
- `RetryPredicate` — reusable classification function type
- `RetryPredicates` — generic predicate helpers such as `anyOf`, `allOf`, `isA`, and `causedBy`
- `RetrySpecs` — generic reusable spec factories such as `none`, `fixed`, `exponential`, and `extend`
- `SimpleRetryExecutor` — built-in reference executor

## Design principles

The retry API is intentionally explicit:

- The executor owns only the retry loop, not the retry policy.
- `RetrySpec` is the only retry configuration type.
- Defaults are ordinary `RetrySpec` values, not hidden state inside executors.
- Extending a default is explicit via `copy(...)`, `RetrySpecs.extend(...)`, or composed predicates.
- Retry wraps caller-chosen work units such as a whole command, aggregate block, or persistence call.

This keeps retry behavior inspectable, copyable, and easy to override per call.

## Behavioral contract

`SimpleRetryExecutor` applies retry in this order after a failure:

1. Rethrow fatal or control-flow exceptions immediately.
2. Stop if `maxAttempts` is exhausted.
3. Build `RetryAttempt`.
4. Evaluate `shouldRetry`.
5. Compute the next delay.
6. Invoke `onRetry`.
7. Wait.
8. Execute again.

Important rules:

- `RetryAttempt.number` starts at `1` for the first failed execution.
- `maxAttempts` counts total executions, including the first try.
- `onRetry` runs only when another attempt will actually occur.
- `RetrySpec.nextDelay` may return `null` to retry immediately with no wait.
- If `onRetry` throws, that exception aborts the retry loop immediately.
- `CancellationException`, `VirtualMachineError`, `ThreadDeath`, and `LinkageError` are never retried.
- `execute` may use millisecond sleep granularity and restores the thread interrupt flag if sleep is interrupted.

## Built-in helpers

### `RetrySpecs.none()`

Use `RetrySpecs.none()` as an explicit opt-out sentinel when a component has a default retry spec but one call must disable retry.

### `RetrySpecs.fixed(...)`

Use when every retry should wait the same amount of time.

Pass `delay = null` to keep the fixed policy but skip waiting entirely.

### `RetrySpecs.exponential(...)`

Use when retry delay should grow by a multiplier and stay capped by `maxDelay`.

### `RetrySpecs.extend(...)`

Use when you already have a base spec and want to add one more retryable classification without introducing implicit merge behavior.

### `RetryPredicates.causedBy<T>()`

Use when retry classification depends on wrapped exceptions instead of only the top-level thrown type.

## Examples

### No retry

```kotlin
val result = SimpleRetryExecutor.execute(RetrySpecs.none()) {
    callService()
}
```

### Fixed retry on one exception type

```kotlin
import io.eventmint.core.retry.RetryPredicates
import io.eventmint.core.retry.RetrySpecs
import io.eventmint.core.retry.SimpleRetryExecutor
import kotlin.time.Duration.Companion.milliseconds

val spec = RetrySpecs.fixed(
    maxAttempts = 3,
    delay = 100.milliseconds,
    shouldRetry = RetryPredicates.isA<MyRetryableException>(),
)

val value = SimpleRetryExecutor.execute(spec) {
    doWork()
}
```

### Extend a shared default explicitly

```kotlin
val base = RetrySpecs.fixed(
    maxAttempts = 3,
    delay = 50.milliseconds,
    shouldRetry = RetryPredicates.isA<MyRetryableException>(),
)

val extended = RetrySpecs.extend(
    base = base,
    extraPredicate = RetryPredicates.causedBy<MyWrappedRetryableException>(),
)
```

### Add observability

```kotlin
val spec = RetrySpecs.fixed(
    maxAttempts = 4,
    delay = 25.milliseconds,
    shouldRetry = RetryPredicates.isA<MyRetryableException>(),
).copy(
    onRetry = { error, attempt, delay ->
        logger.warn("retry {} after {} because {}", attempt.number, delay, error.message)
    },
)
```

## How higher modules use it

`eventmint-cqrs-es` builds on this API with:

- whole-block retry for optimistic concurrency (`AggregateOutOfDate`)
- flush-call retry for transient persistence failures
- explicit default vs override resolution using `RetrySpec?`

See that module's handler and command-bus docs for aggregate-specific examples.

## See also

- [Design principles](design-principles.md)
- [Architecture](architecture.md)
- Tests under **`src/test/kotlin/io/eventmint/core/retry`**
