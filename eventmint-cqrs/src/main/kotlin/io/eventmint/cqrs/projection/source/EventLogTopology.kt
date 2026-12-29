package io.eventmint.cqrs.projection.source

/**
 * Compatibility alias for [io.eventmint.core.event.EventLogTopology].
 *
 * New code should import the core type. This alias keeps existing CQRS imports compiling.
 */
@Deprecated(
    message = "Moved to io.eventmint.core.event.EventLogTopology",
    replaceWith = ReplaceWith("EventLogTopology", "io.eventmint.core.event.EventLogTopology"),
)
typealias EventLogTopology = io.eventmint.core.event.EventLogTopology
