package io.eventmint.cqrs.projection

/**
 * Declarative filter on event **type** string for a [ProjectorDefinition].
 * Runners or sources apply this when reading from a bus or log.
 */
sealed interface EventSelector {
    data object All : EventSelector

    data class Types(
        val eventTypes: Set<String>,
    ) : EventSelector {
        init {
            require(eventTypes.isNotEmpty()) { "eventTypes must not be empty" }
            require(eventTypes.none { it.isBlank() }) { "eventTypes must not contain blank values" }
        }
    }
}

fun EventSelector.matches(eventType: String): Boolean =
    when (this) {
        EventSelector.All -> true
        is EventSelector.Types -> eventType in eventTypes
    }
