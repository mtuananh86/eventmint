package io.eventmint.core.config

import kotlinx.datetime.Instant
import kotlinx.datetime.LocalDate
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.LocalTime
import kotlin.time.Duration

/**
 * Coercion logic used by [Config].
 *
 * Handles the most common type mismatches that occur when loading config from
 * external sources (YAML, environment variables, maps):
 * - Numeric widening/narrowing (Int ↔ Long, Number → Double/Float).
 * - String-to-primitive conversions.
 * - String-to-time-type conversions (ISO 8601 / Kotlin duration format).
 */
@Suppress("UNCHECKED_CAST")
internal fun <T : Any> coerceValue(key: ConfigKey<T>, raw: Any): T {
    if (key.type.isInstance(raw)) return raw as T
    val coerced: Any? = when (key.type) {
        // ── Numeric ───────────────────────────────────────────────────────────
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

        // ── Primitive ─────────────────────────────────────────────────────────
        Boolean::class -> when (raw) {
            is String -> raw.toBooleanStrictOrNull() ?: throw coerceError(key, raw)
            else -> null
        }

        String::class -> raw.toString()

        // ── Duration ─────────────────────────────────────────────────────────
        // Accepts Kotlin format ("30s", "5m", "1h 30m") and ISO 8601 ("PT30S").
        // Numeric raw values are not coerced — unit would be ambiguous.
        Duration::class -> when (raw) {
            is String -> runCatching { Duration.parse(raw) }.getOrNull()
                ?: runCatching { Duration.parseIsoString(raw) }.getOrNull()
                ?: throw coerceError(key, raw)

            else -> null
        }

        // ── kotlinx-datetime ──────────────────────────────────────────────────
        // All accept their respective ISO 8601 string representations.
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

        // ── Nested Config ─────────────────────────────────────────────────────
        // Map<String,Any> (e.g. from YAML) → Config.
        Config::class -> when (raw) {
            is Config -> {
                raw
            }

            is Map<*, *> -> {
                @Suppress("UNCHECKED_CAST")
                Config.fromMap(raw as Map<String, Any>)
            }

            else -> {
                null
            }
        }

        // ── Raw map ───────────────────────────────────────────────────────────
        // Config → toMap(); Map passthrough.
        Map::class -> when (raw) {
            is Map<*, *> -> {
                @Suppress("UNCHECKED_CAST")
                raw as Map<String, Any>
            }

            is Config -> {
                raw.toMap()
            }

            else -> {
                null
            }
        }

        else -> null
    }
    return coerced as? T ?: throw coerceError(key, raw)
}

/**
 * Recursively flattens a stored value for [Config.toMap].
 *
 * Nested [Config] values are converted to their raw map representations so that
 * the result is a plain `Map<String, Any>` tree — safe for serialization,
 * logging, and interop.
 */
internal fun flattenValue(v: Any): Any = when (v) {
    is Config -> v.toMap()
    else -> v
}

private fun coerceError(key: ConfigKey<*>, raw: Any) = ClassCastException(
    "Config key '${key.name}': cannot coerce ${raw::class.simpleName} to ${key.type.simpleName}",
)
