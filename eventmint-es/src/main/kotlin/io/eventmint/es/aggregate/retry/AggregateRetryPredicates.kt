package io.eventmint.es.aggregate.retry

import io.eventmint.core.retry.RetryPredicate
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.es.exception.RetryablePersistenceException

/**
 * Aggregate-specific retry classifiers for optimistic concurrency and persistence failures.
 *
 * [io.eventmint.es.exception.AggregateDeliveryFailed] is not retryable here:
 * the domain write already committed. Retrying the command as a persist failure can duplicate events.
 * [io.eventmint.es.exception.AmbiguousCommitException] is not retryable here: the commit outcome
 * is unknown until the persist attempt's event ids are resolved.
 */
object AggregateRetryPredicates {
    fun aggregateConflict(): RetryPredicate = { t, _ ->
        t is AggregateOutOfDate
    }

    fun transientPersistence(): RetryPredicate = { t, _ ->
        t is RetryablePersistenceException
    }
}
