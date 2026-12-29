package io.eventmint.core.util

/**
 * A component that holds transient mutable state and can be explicitly released.
 *
 * Calling [dispose] discards any pending work and frees all held references.
 * Implementations should be safe to call at any time; subsequent calls after
 * the first are a no-op or idempotent.
 */
interface Disposable {
    fun dispose()
}
