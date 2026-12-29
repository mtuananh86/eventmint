package io.eventmint.cqes.handler

import io.eventmint.core.retry.RetrySpec
import io.eventmint.core.retry.RetrySpecs

/**
 * Options for [AggregateHandler.create], [AggregateHandler.update], and async variants.
 *
 * [retry] re-runs the entire block from scratch (fresh scope, load/create flow, business logic, and
 * flush). Use when domain logic is safe to replay on failure.
 *
 * [flushRetry] applies only to the persistence phase after the block body returns successfully:
 * each `AggregateStore.create` and `AggregateStore.append` call is retried independently with the same
 * already-computed events. Each append retry uses the same expected version as the first attempt for
 * that batch; there is no store reload inside the append. Use this for transient persistence failures,
 * not optimistic concurrency rebasing.
 *
 * Resolution rules:
 * - `null` means use the handler's configured default for that field, if any.
 * - [RetrySpecs.none] is the explicit opt-out sentinel when a default exists.
 * - Any other non-null [RetrySpec] is a full override; there is no implicit merge.
 */
data class AggregateHandlerOptions(
    val retry: RetrySpec? = null,
    val flushRetry: RetrySpec? = null,
)

val defaultAggHandlerOptions = AggregateHandlerOptions()
