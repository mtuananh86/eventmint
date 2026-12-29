package io.eventmint.cqes.aggregate

import io.eventmint.core.retry.RetrySpec
import io.eventmint.es.exception.AggregateDeliveryFailed
import io.eventmint.es.exception.AmbiguousCommitException

/**
 * Drops retries for failures that already persisted domain events.
 *
 * A persisted command must not be retried as though the write had failed. Built-in aggregate
 * retry specs already reject these errors; this guard also covers a caller spec that retries
 * every exception.
 */
internal fun RetrySpec.excludingPersistedWriteFailures(): RetrySpec =
    copy(
        shouldRetry = { failure, attempt ->
            !failure.isPersistedWriteFailure() && shouldRetry(failure, attempt)
        },
    )

internal fun Throwable.isPersistedWriteFailure(): Boolean {
    var current: Throwable? = this
    while (current != null) {
        if (current is AggregateDeliveryFailed || current is AmbiguousCommitException) {
            return true
        }
        current = current.cause
    }
    return false
}
