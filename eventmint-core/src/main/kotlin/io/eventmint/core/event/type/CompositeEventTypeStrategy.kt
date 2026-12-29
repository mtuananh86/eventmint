package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Composite event-type strategy using ordered forward resolvers.
 *
 * Recommended bootstrap:
 * - gather event classes from one or more [EventTypeCatalog] sources
 * - pass them as [knownEventClasses]
 * - order [resolvers] from strongest to weakest (e.g. overrides, annotation, fallback)
 */
class CompositeEventTypeStrategy(
    private val knownEventClasses: Set<Class<out Event>>,
    private val resolvers: List<ClassToTypeResolver>,
) : EventTypeStrategy {
    private val typeByClass: Map<Class<out Event>, String>
    private val classByType: Map<String, Class<out Event>>

    init {
        require(knownEventClasses.isNotEmpty()) { "knownEventClasses must not be empty" }
        require(resolvers.isNotEmpty()) { "resolvers must not be empty" }

        val computedTypeByClass = linkedMapOf<Class<out Event>, String>()
        for (clazz in knownEventClasses) {
            val resolvedType =
                resolvers
                    .asSequence()
                    .mapNotNull { it.tryResolve(clazz) }
                    .firstOrNull()
                    ?: error("No event type could be resolved for class: ${clazz.name}")
            computedTypeByClass[clazz] = resolvedType
        }

        val computedClassByType = linkedMapOf<String, Class<out Event>>()
        for ((clazz, type) in computedTypeByClass) {
            val existing = computedClassByType.putIfAbsent(type, clazz)
            require(existing == null) {
                "Duplicate resolved event type '$type' for classes ${existing?.name} and ${clazz.name}"
            }
        }

        typeByClass = computedTypeByClass
        classByType = computedClassByType
    }

    override fun typeOf(eventClass: Class<out Event>): String =
        typeByClass[eventClass] ?: error("No event type resolved for class: ${eventClass.name}")

    override fun classFor(type: String): Class<out Event> =
        classByType[type] ?: error("No event class found for type: $type")
}
