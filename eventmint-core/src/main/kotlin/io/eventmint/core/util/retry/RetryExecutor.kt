package io.eventmint.core.retry

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlin.time.Duration

/**
 * Pluggable retry engine that executes work using the supplied [RetrySpec].
 *
 * Implementations own only the execution loop. Retry configuration stays in [RetrySpec] so callers can
 * reuse, copy, and override policies explicitly per execution.
 */
interface RetryExecutor {
    /** Runs [block] with [spec] and blocking waits between attempts. */
    fun <T> execute(
        spec: RetrySpec,
        block: () -> T,
    ): T

    /** Runs [block] with [spec] and suspend-friendly waits between attempts. */
    suspend fun <T> executeAsync(
        spec: RetrySpec,
        block: suspend () -> T,
    ): T
}

/**
 * Describes the failed execution currently being evaluated for retry.
 *
 * @param number 1-based ordinal of the failed execution currently under retry evaluation.
 * @param maxAttempts Total executions allowed, including the first execution.
 */
data class RetryAttempt(
    val number: Int,
    val maxAttempts: Int,
)

/** Function type used to classify whether a failure should be retried. */
typealias RetryPredicate = (Throwable, RetryAttempt) -> Boolean

/**
 * Complete retry configuration for one execution.
 *
 * Equality and hash behavior should not be treated as stable behavioral identity because this type
 * contains function-valued fields.
 */
data class RetrySpec(
    val maxAttempts: Int = 3,
    val shouldRetry: RetryPredicate,
    val nextDelay: (Throwable, RetryAttempt) -> Duration? = { _, _ -> null },
    val onRetry: (Throwable, RetryAttempt, Duration?) -> Unit = { _, _, _ -> },
) {
    init {
        require(maxAttempts >= 1) { "maxAttempts must be at least 1, got $maxAttempts" }
    }
}

/**
 * Reference stateless retry engine.
 *
 * Fatal/control-flow failures are rethrown immediately and never reach [RetrySpec.shouldRetry].
 * If [RetrySpec.onRetry] throws, that exception aborts the retry loop as-is.
 */
object SimpleRetryExecutor : RetryExecutor {
    override fun <T> execute(
        spec: RetrySpec,
        block: () -> T,
    ): T {
        var attemptNumber = 1
        while (true) {
            try {
                return block()
            } catch (t: Throwable) {
                val nextAttempt = prepareNextAttempt(spec, attemptNumber, t)
                sleepBlocking(nextAttempt.delay)
                attemptNumber++
            }
        }
    }

    override suspend fun <T> executeAsync(
        spec: RetrySpec,
        block: suspend () -> T,
    ): T {
        var attemptNumber = 1
        while (true) {
            try {
                return block()
            } catch (t: Throwable) {
                val nextAttempt = prepareNextAttempt(spec, attemptNumber, t)
                waitAsync(nextAttempt.delay)
                attemptNumber++
            }
        }
    }

    private fun prepareNextAttempt(
        spec: RetrySpec,
        attemptNumber: Int,
        failure: Throwable,
    ): PreparedRetry {
        RetryFailures.throwIfFatal(failure)
        if (RetryFailures.shouldSkipRetry(failure)) {
            throw failure
        }
        if (attemptNumber >= spec.maxAttempts) {
            throw failure
        }

        val attempt = RetryAttempt(
            number = attemptNumber,
            maxAttempts = spec.maxAttempts,
        )
        if (!spec.shouldRetry(failure, attempt)) {
            throw failure
        }

        val retryDelay = spec.nextDelay(failure, attempt)
        spec.onRetry(failure, attempt, retryDelay)
        return PreparedRetry(delay = retryDelay)
    }

    private fun sleepBlocking(delay: Duration?) {
        if (delay == null || !delay.isPositive()) {
            return
        }
        try {
            Thread.sleep(delay.inWholeMilliseconds)
        } catch (ie: InterruptedException) {
            Thread.currentThread().interrupt()
            throw ie
        }
    }

    private suspend fun waitAsync(delay: Duration?) {
        if (delay != null && delay.isPositive()) {
            delay(delay)
        }
    }

    private data class PreparedRetry(
        val delay: Duration?,
    )
}
