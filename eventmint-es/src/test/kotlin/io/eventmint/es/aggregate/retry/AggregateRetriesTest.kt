package io.eventmint.es.aggregate.retry

import io.eventmint.core.retry.RetryAttempt
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.exception.RetryablePersistenceException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class AggregateRetriesTest {
    @Test
    fun `none never retries`() {
        val spec = AggregateRetries.none()
        assertEquals(1, spec.maxAttempts)
        assertFalse(spec.shouldRetry(IllegalStateException("x"), RetryAttempt(1, 1)))
    }

    @Test
    fun `aggregate conflict retries only optimistic lock failures`() {
        val spec = AggregateRetries.aggregateConflict(maxAttempts = 4)
        assertEquals(4, spec.maxAttempts)
        assertTrue(spec.shouldRetry(AggregateOutOfDate(AggregateId("a-1")), RetryAttempt(1, 4)))
        assertFalse(spec.shouldRetry(RetryablePersistenceException("db"), RetryAttempt(1, 4)))
    }

    @Test
    fun `transient persistence retries only retryable persistence failures`() {
        val spec =
            AggregateRetries.transientPersistence(
                maxAttempts = 2,
                delay = { 5.milliseconds },
            )
        assertEquals(2, spec.maxAttempts)
        assertEquals(5.milliseconds, spec.nextDelay(RetryablePersistenceException("db"), RetryAttempt(1, 2)))
        assertTrue(spec.shouldRetry(RetryablePersistenceException("db"), RetryAttempt(1, 2)))
        assertFalse(spec.shouldRetry(AggregateOutOfDate(AggregateId("a-1")), RetryAttempt(1, 2)))
    }
}
