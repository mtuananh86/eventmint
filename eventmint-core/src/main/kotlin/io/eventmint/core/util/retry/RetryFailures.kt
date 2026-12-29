package io.eventmint.core.retry

import kotlinx.coroutines.CancellationException

/** Shared fatal/skip classification used by retry executors and tests. */
object RetryFailures {
    fun throwIfFatal(t: Throwable) {
        when (t) {
            is CancellationException,
            is VirtualMachineError,
            is ThreadDeath,
            is LinkageError,
            -> throw t
        }
    }

    fun shouldSkipRetry(t: Throwable): Boolean =
        t is CancellationException ||
            t is Error ||
            t is IllegalArgumentException ||
            t is IllegalStateException ||
            t is IndexOutOfBoundsException ||
            t is UnsupportedOperationException ||
            t is ArithmeticException ||
            t is NumberFormatException ||
            t is NullPointerException ||
            t is ClassCastException ||
            t is ConcurrentModificationException
}
