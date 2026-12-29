package io.eventmint.core.retry

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Nested
import java.util.ConcurrentModificationException
import kotlin.coroutines.cancellation.CancellationException
import kotlin.math.min
import kotlin.math.pow
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.ZERO
import kotlin.time.Duration.Companion.milliseconds

private class RetryableFailure(
    message: String = "retryable",
) : RuntimeException(message)

private class TestFatalError(
    message: String,
) : Error(message)

private object RetryableMarker : RuntimeException()

private class RetryableWrapper(
    cause: Throwable,
) : RuntimeException(cause)

class RetryExecutorTest {
    @Nested
    inner class FixedDelay {
        @Test
        fun `uses constant delay before each retry`() {
            val delays = mutableListOf<Long>()
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                nextDelay = { _, _ -> 15.milliseconds },
                onRetry = { _, _, d -> delays += requireNotNull(d).inWholeMilliseconds },
            )
            var n = 0
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) {
                    n++
                    throw RetryableFailure()
                }
            }
            assertEquals(3, n)
            assertEquals(listOf(15L, 15L), delays)
        }

        @Test
        fun `factory fixed matches constant delay`() {
            val spec = RetrySpecs.fixed(
                maxAttempts = 3,
                delay = 15.milliseconds,
                shouldRetry = { _, _ -> true },
            )
            var n = 0
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) {
                    n++
                    throw RetryableFailure()
                }
            }
            assertEquals(3, n)
        }
    }

    @Nested
    inner class ExponentialDelay {
        @Test
        fun `doubles delay capped by maxDelay`() {
            val delays = mutableListOf<Long>()
            val spec = RetrySpec(
                maxAttempts = 4,
                shouldRetry = { _, _ -> true },
                nextDelay = { _, ra ->
                    val idx = ra.number - 1
                    val computed = 10L * 2.0.pow(idx.toDouble()).toLong()
                    min(computed, 25L).milliseconds
                },
                onRetry = { _, _, d -> delays += requireNotNull(d).inWholeMilliseconds },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) { throw RetryableFailure() }
            }
            assertEquals(listOf(10L, 20L, 25L), delays)
        }

        @Test
        fun `factory matches capped exponential curve`() {
            val spec = RetrySpecs.exponential(
                maxAttempts = 4,
                initialDelay = 10.milliseconds,
                multiplier = 2.0,
                maxDelay = 25.milliseconds,
                shouldRetry = { _, _ -> true },
            )
            var n = 0
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) {
                    n++
                    throw RetryableFailure()
                }
            }
            assertEquals(4, n)
        }
    }

    @Nested
    inner class ShouldRetryPredicate {
        @Test
        fun `stops when predicate returns false`() {
            val spec = RetrySpec(
                maxAttempts = 5,
                shouldRetry = { t, _ -> t === RetryableMarker },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) { throw RetryableFailure("no") }
            }
            var markerAttempts = 0
            assertFailsWith<RetryableMarker> {
                SimpleRetryExecutor.execute(spec) {
                    markerAttempts++
                    throw RetryableMarker
                }
            }
            assertEquals(5, markerAttempts)
        }
    }

    @Nested
    inner class OnRetryCallback {
        @Test
        fun `onRetry receives null when retry delay is disabled`() {
            val seen = mutableListOf<kotlin.time.Duration?>()
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                nextDelay = { _, _ -> null },
                onRetry = { _, _, d -> seen += d },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) { throw RetryableFailure() }
            }
            assertEquals(listOf<kotlin.time.Duration?>(null, null), seen)
        }

        @Test
        fun `onRetry runs only when another attempt will follow`() {
            val attempts = mutableListOf<Int>()
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                nextDelay = { _, _ -> ZERO },
                onRetry = { _, ra, _ -> attempts += ra.number },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) { throw RetryableFailure() }
            }
            assertEquals(listOf(1, 2), attempts)
        }

        @Test
        fun `onRetry does not run on success`() {
            var calls = 0
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                onRetry = { _, _, _ -> calls++ },
            )
            val v = SimpleRetryExecutor.execute(spec) { 42 }
            assertEquals(42, v)
            assertEquals(0, calls)
        }

        @Test
        fun `onRetry throwing aborts retry loop`() {
            val original = RetryableFailure("original")
            val hookFailure = IllegalArgumentException("hook")
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                onRetry = { _, _, _ -> throw hookFailure },
            )
            val thrown = assertFailsWith<IllegalArgumentException> {
                SimpleRetryExecutor.execute(spec) { throw original }
            }
            assertEquals(hookFailure, thrown)
            assertTrue(thrown.suppressed.isEmpty())
            assertEquals(null, thrown.cause)
        }
    }

    @Nested
    inner class FatalAndCancellation {
        @Test
        fun `never retries CancellationException`() = runBlocking {
            val spec = RetrySpec(maxAttempts = 5, shouldRetry = { _, _ -> true })
            assertFailsWith<CancellationException> {
                SimpleRetryExecutor.executeAsync(spec) { throw CancellationException("cancel") }
            }
        }

        @Test
        fun `never retries Error`() {
            val spec = RetrySpec(maxAttempts = 5, shouldRetry = { _, _ -> true })
            assertFailsWith<TestFatalError> {
                SimpleRetryExecutor.execute(spec) { throw TestFatalError("boom") }
            }
        }
    }

    @Nested
    inner class AttemptSemantics {
        @Test
        fun `RetryAttempt number is 1-based on first failure`() {
            var seen: RetryAttempt? = null
            val spec = RetrySpec(
                maxAttempts = 2,
                shouldRetry = { _, ra ->
                    seen = ra
                    false
                },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) { throw RetryableFailure() }
            }
            assertEquals(RetryAttempt(1, 2), seen)
        }

        @Test
        fun `maxAttempts includes the first attempt`() {
            var n = 0
            val spec = RetrySpec(maxAttempts = 1, shouldRetry = { _, _ -> true })
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) {
                    n++
                    throw RetryableFailure()
                }
            }
            assertEquals(1, n)
        }
    }

    @Nested
    inner class RetrySpecsNone {
        @Test
        fun `none executes block once`() {
            var n = 0
            val spec = RetrySpecs.none()
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.execute(spec) {
                    n++
                    throw RetryableFailure()
                }
            }
            assertEquals(1, n)
        }
    }

    @Nested
    inner class AsyncExecution {
        @Test
        fun `executeAsync mirrors blocking semantics`() = runBlocking {
            val attempts = mutableListOf<Int>()
            val spec = RetrySpec(
                maxAttempts = 3,
                shouldRetry = { _, _ -> true },
                nextDelay = { _, _ -> ZERO },
                onRetry = { _, ra, _ -> attempts += ra.number },
            )
            assertFailsWith<RetryableFailure> {
                SimpleRetryExecutor.executeAsync(spec) { throw RetryableFailure() }
            }
            assertEquals(listOf(1, 2), attempts)
        }
    }

    @Nested
    inner class PredicateHelpers {
        @Test
        fun `causedBy checks cause chain explicitly`() {
            val spec = RetrySpecs.fixed(
                maxAttempts = 2,
                delay = ZERO,
                shouldRetry = RetryPredicates.causedBy<RetryableMarker>(),
            )
            var attempts = 0
            assertFailsWith<RetryableWrapper> {
                SimpleRetryExecutor.execute(spec) {
                    attempts++
                    throw RetryableWrapper(RetryableMarker)
                }
            }
            assertEquals(2, attempts)
        }

        @Test
        fun `extend composes retry predicates explicitly`() {
            val base = RetrySpecs.fixed(
                maxAttempts = 2,
                delay = ZERO,
                shouldRetry = { _, _ -> false },
            )
            val extended = RetrySpecs.extend(base, RetryPredicates.isA<RetryableMarker>())
            var attempts = 0
            assertFailsWith<RetryableMarker> {
                SimpleRetryExecutor.execute(extended) {
                    attempts++
                    throw RetryableMarker
                }
            }
            assertEquals(2, attempts)
        }
    }

    @Nested
    inner class SkipRetryClassification {
        @Test
        fun `shouldSkipRetry lists programmer and invariant exceptions`() {
            assertTrue(RetryFailures.shouldSkipRetry(IllegalArgumentException("bad")))
            assertTrue(RetryFailures.shouldSkipRetry(IllegalStateException("bad state")))
            assertTrue(RetryFailures.shouldSkipRetry(NullPointerException("npe")))
            assertTrue(RetryFailures.shouldSkipRetry(ConcurrentModificationException("concurrent")))
            assertFalse(RetryFailures.shouldSkipRetry(RetryableFailure()))
        }

        @Test
        fun `execute does not retry skipped exceptions`() {
            var attempts = 0
            val spec = RetrySpec(
                maxAttempts = 5,
                shouldRetry = { _, _ -> true },
            )
            assertFailsWith<IllegalArgumentException> {
                SimpleRetryExecutor.execute(spec) {
                    attempts++
                    throw IllegalArgumentException("bad")
                }
            }
            assertEquals(1, attempts)
        }

        @Test
        fun `executeAsync does not retry skipped exceptions or call predicate`() = runBlocking {
            var attempts = 0
            var predicateCalls = 0
            val spec = RetrySpec(
                maxAttempts = 5,
                shouldRetry = { _, _ ->
                    predicateCalls++
                    true
                },
            )
            assertFailsWith<IllegalStateException> {
                SimpleRetryExecutor.executeAsync(spec) {
                    attempts++
                    throw IllegalStateException("bad state")
                }
            }
            assertEquals(1, attempts)
            assertEquals(0, predicateCalls)
        }
    }
}
