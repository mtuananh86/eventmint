package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Application/module-level catalog of known event classes.
 *
 * Use one catalog per bounded context/module and merge them at bootstrap time.
 */
fun interface EventTypeCatalog {
    fun classes(): Set<Class<out Event>>
}

/**
 * Bootstrap helper that merges catalogs and builds a [CompositeEventTypeStrategy].
 */
fun compositeEventTypeStrategy(
    catalogs: Iterable<EventTypeCatalog>,
    resolvers: List<ClassToTypeResolver>,
): CompositeEventTypeStrategy {
    val allKnownEvents = linkedSetOf<Class<out Event>>()
    for (catalog in catalogs) {
        allKnownEvents += catalog.classes()
    }
    return CompositeEventTypeStrategy(
        knownEventClasses = allKnownEvents,
        resolvers = resolvers,
    )
}
