package io.eventmint.cqes.aggregate

import io.eventmint.core.event.MapEventMetadata
import io.eventmint.cqrs.command.CommandContext

/**
 * Persistence metadata for [AggregateScope.emit] from a [CommandContext]
 * (correlation, causation, actor, normalized custom keys).
 *
 * [CommandContext.metadata] is runtime [io.eventmint.core.metadata.MutableMetadata].
 * This helper converts that bag into persisted [MapEventMetadata].
 * Aggregate scopes do not retain [CommandContext]; pass this metadata into
 * [AggregateScope.emit] overloads that accept metadata.
 */
fun CommandContext.appendMetadata(): MapEventMetadata {
    val custom =
        if (metadata.isEmpty()) {
            emptyMap()
        } else {
            MetadataNormalizer.normalizeMap(metadata.toMap())
        }
    val collisions = custom.keys.intersect(MetadataFields.RESERVED_KEYS)
    require(collisions.isEmpty()) {
        "CommandContext.metadata uses reserved key(s): ${collisions.sorted()}"
    }
    val values = LinkedHashMap<String, Any?>().apply {
        putAll(custom)
        put(MetadataFields.CORRELATION_ID, correlationId.value)
        causationId?.let { put(MetadataFields.CAUSATION_ID, it.value) }
        auth?.let { put(MetadataFields.ACTOR_ID, it.principalId) }
    }
    return MapEventMetadata(values)
}
