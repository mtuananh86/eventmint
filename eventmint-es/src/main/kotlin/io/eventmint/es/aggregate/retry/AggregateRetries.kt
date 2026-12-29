package io.eventmint.es.aggregate.retry

import io.eventmint.core.retry.RetryAttempt
import io.eventmint.core.retry.RetrySpec
import io.eventmint.core.retry.RetrySpecs
import kotlin.time.Duration

/** Reusable retry specs for aggregate workflows and transient persistence calls. */
object AggregateRetries {
    fun none(): RetrySpec = RetrySpecs.none()

    fun aggregateConflict(
        maxAttempts: Int = 3,
        delay: (RetryAttempt) -> Duration? = { null },
    ): RetrySpec = RetrySpec(
        maxAttempts = maxAttempts,
        shouldRetry = AggregateRetryPredicates.aggregateConflict(),
        nextDelay = { _, attempt -> delay(attempt) },
    )

    fun transientPersistence(
        maxAttempts: Int = 3,
        delay: (RetryAttempt) -> Duration? = { null },
    ): RetrySpec = RetrySpec(
        maxAttempts = maxAttempts,
        shouldRetry = AggregateRetryPredicates.transientPersistence(),
        nextDelay = { _, attempt -> delay(attempt) },
    )
}
