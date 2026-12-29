package io.eventmint.core.retry

/** Generic retry predicate helpers for composing retry policies explicitly. */
object RetryPredicates {
    fun anyOf(vararg predicates: RetryPredicate): RetryPredicate = { t, attempt ->
        predicates.any { it(t, attempt) }
    }

    fun allOf(vararg predicates: RetryPredicate): RetryPredicate = { t, attempt ->
        predicates.all { it(t, attempt) }
    }

    inline fun <reified T : Throwable> isA(): RetryPredicate = { t, _ ->
        t is T
    }

    inline fun <reified T : Throwable> causedBy(maxDepth: Int = 20): RetryPredicate = predicate@{ t, _ ->
        var current: Throwable? = t
        var depth = 0
        while (current != null && depth < maxDepth) {
            if (current is T) return@predicate true
            current = current.cause
            depth++
        }
        false
    }
}
