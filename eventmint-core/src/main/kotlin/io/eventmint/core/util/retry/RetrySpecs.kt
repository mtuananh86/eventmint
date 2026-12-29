package io.eventmint.core.retry

import kotlin.math.min
import kotlin.math.pow
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** Built-in retry spec factories for generic use across EventMint modules. */
object RetrySpecs {
    /** Explicit opt-out sentinel: a single execution with no retry. */
    fun none(): RetrySpec = RetrySpec(
        maxAttempts = 1,
        shouldRetry = { _, _ -> false },
        nextDelay = { _, _ -> null },
    )

    /** Fixed delay before every retry attempt after a retryable failure. */
    fun fixed(
        maxAttempts: Int,
        delay: Duration?,
        shouldRetry: RetryPredicate,
        onRetry: (Throwable, RetryAttempt, Duration?) -> Unit = { _, _, _ -> },
    ): RetrySpec = RetrySpec(
        maxAttempts = maxAttempts,
        shouldRetry = shouldRetry,
        nextDelay = { _, _ -> delay },
        onRetry = onRetry,
    )

    /**
     * Exponential backoff before each retry: for failed attempt [RetryAttempt.number] = `n`,
     * delay = `min(initialDelay * multiplier^(n - 1), maxDelay)`.
     */
    fun exponential(
        maxAttempts: Int,
        initialDelay: Duration,
        multiplier: Double,
        maxDelay: Duration,
        shouldRetry: RetryPredicate,
        onRetry: (Throwable, RetryAttempt, Duration?) -> Unit = { _, _, _ -> },
    ): RetrySpec = RetrySpec(
        maxAttempts = maxAttempts,
        shouldRetry = shouldRetry,
        nextDelay = { _, attempt ->
            val power = (attempt.number - 1).toDouble()
            val computed = initialDelay.inWholeMilliseconds * multiplier.pow(power)
            min(computed.toLong(), maxDelay.inWholeMilliseconds).milliseconds
        },
        onRetry = onRetry,
    )

    /** Extends [base] by allowing an additional retry classification. */
    fun extend(
        base: RetrySpec,
        extraPredicate: RetryPredicate,
    ): RetrySpec = base.copy(
        shouldRetry = RetryPredicates.anyOf(base.shouldRetry, extraPredicate),
    )
}
