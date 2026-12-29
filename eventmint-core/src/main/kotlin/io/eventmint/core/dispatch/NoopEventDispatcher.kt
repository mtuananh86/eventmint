package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent

/**
 * Shared no-op [EventDispatcher]. Dispatched lists are discarded. Useful as a default or test
 * stand-in when no in-process fan-out is needed.
 */
object NoopEventDispatcher : EventDispatcher {
    override fun dispatch(events: List<DispatchedEvent>) {}
}
