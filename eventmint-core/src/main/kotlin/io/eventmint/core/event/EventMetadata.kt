package io.eventmint.core.event

/**
 * Application envelope data stored beside a domain [Event].
 *
 * Domain events stay free of tracing, actor, and request fields. An application defines one
 * metadata class for every context and casts to that class when it reads a delivery.
 */
interface EventMetadata

/** Empty metadata used when a write or delivery has no envelope data. */
data object EmptyEventMetadata : EventMetadata

/**
 * Map-backed metadata for applications that store envelope fields as named values.
 *
 * Prefer a single application metadata class when the fields are known. This type exists so
 * the default codec can persist simple maps without forcing every app to write a codec first.
 */
data class MapEventMetadata(
    val values: Map<String, Any?> = emptyMap(),
) : EventMetadata
