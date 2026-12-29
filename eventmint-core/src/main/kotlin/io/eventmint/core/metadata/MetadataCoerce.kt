package io.eventmint.core.metadata

import kotlinx.datetime.Instant
import kotlinx.datetime.LocalDate
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.LocalTime
import kotlin.time.Duration

/**
 * Shared coercion logic used by both [Metadata] and [MutableMetadata].
 *
 * Runtime bags are usually populated with already-typed values. Coercion still
 * accepts numeric widening and ISO / Kotlin time strings so map-backed entries
 * remain readable through typed keys.
 */
@Suppress("UNCHECKED_CAST")
internal fun <T : Any> coerceMetadataValue(key: MetadataKey<T>, raw: Any): T {
    if (key.type.isInstance(raw)) return raw as T
    val coerced: Any? = when (key.type) {
        Long::class -> when (raw) {
            is Number -> raw.toLong()
            is String -> raw.toLongOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        Int::class -> when (raw) {
            is Number -> raw.toInt()
            is String -> raw.toIntOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        Double::class -> when (raw) {
            is Number -> raw.toDouble()
            is String -> raw.toDoubleOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        Float::class -> when (raw) {
            is Number -> raw.toFloat()
            is String -> raw.toFloatOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        Boolean::class -> when (raw) {
            is String -> raw.toBooleanStrictOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        String::class -> raw.toString()

        Duration::class -> when (raw) {
            is String -> runCatching { Duration.parse(raw) }.getOrNull()
                ?: runCatching { Duration.parseIsoString(raw) }.getOrNull()
                ?: throw coerceError(key, raw)

            else -> null
        }

        Instant::class -> when (raw) {
            is String -> runCatching { Instant.parse(raw) }.getOrElse { throw coerceError(key, raw) }
            else -> null
        }

        LocalDate::class -> when (raw) {
            is String -> runCatching { LocalDate.parse(raw) }.getOrElse { throw coerceError(key, raw) }
            else -> null
        }

        LocalDateTime::class -> when (raw) {
            is String -> runCatching { LocalDateTime.parse(raw) }.getOrElse { throw coerceError(key, raw) }
            else -> null
        }

        LocalTime::class -> when (raw) {
            is String -> runCatching { LocalTime.parse(raw) }.getOrElse { throw coerceError(key, raw) }
            else -> null
        }

        Map::class -> when (raw) {
            is Map<*, *> -> {
                @Suppress("UNCHECKED_CAST")
                raw as Map<String, Any>
            }

            else -> {
                null
            }
        }

        else -> null
    }
    return coerced as? T ?: throw coerceError(key, raw)
}

private fun coerceError(key: MetadataKey<*>, raw: Any) = ClassCastException(
    "Metadata key '${key.name}': cannot coerce ${raw::class.simpleName} to ${key.type.simpleName}",
)
