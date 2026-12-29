package io.eventmint.es.aggregate.repository

import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.dispatch.NoopEventDispatcher
import io.eventmint.es.event.repository.EventStore

/**
 * Composes the default [AggregateStore] for an [EventStore] and [EventDispatcher].
 */
fun buildAggregateStore(
    eventStore: EventStore,
    eventDispatcher: EventDispatcher = NoopEventDispatcher,
): AggregateStore =
    object :
        AggregateStore,
        AggregateLoader by DefaultAggregateLoader(eventStore),
        AggregateCreator by DefaultAggregateCreator(eventStore, eventDispatcher),
        AggregateAppender by DefaultAggregateAppender(eventStore, eventDispatcher) {}

fun buildAggregateAppender(
    eventStore: EventStore,
    eventDispatcher: EventDispatcher = NoopEventDispatcher,
): AggregateAppender = DefaultAggregateAppender(eventStore, eventDispatcher)
