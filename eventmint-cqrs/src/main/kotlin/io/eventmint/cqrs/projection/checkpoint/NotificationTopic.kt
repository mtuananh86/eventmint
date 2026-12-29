package io.eventmint.cqrs.projection.checkpoint

/**
 * Compatibility alias for [io.eventmint.core.event.NotificationTopic].
 *
 * New code should import the core type. This alias keeps existing CQRS imports compiling.
 */
@Deprecated(
    message = "Moved to io.eventmint.core.event.NotificationTopic",
    replaceWith = ReplaceWith("NotificationTopic", "io.eventmint.core.event.NotificationTopic"),
)
typealias NotificationTopic = io.eventmint.core.event.NotificationTopic
