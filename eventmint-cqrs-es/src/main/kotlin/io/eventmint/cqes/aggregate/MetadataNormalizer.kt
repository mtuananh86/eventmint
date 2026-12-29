package io.eventmint.cqes.aggregate

import kotlinx.datetime.Instant

/**
 * Normalizes command metadata values to a persistence-safe shape.
 *
 * Supported leaf values:
 * - String / Boolean / numeric primitives
 * - Char (as String)
 * - Instant (as ISO string)
 * - Enum (as enum name)
 *
 * Container support:
 * - List / Set of supported values
 * - Map<String, supported-value>
 */
internal object MetadataNormalizer {
    fun normalizeMap(input: Map<String, Any>): Map<String, Any> =
        input.mapValues { (_, value) -> normalizeValue(value) }

    private fun normalizeValue(value: Any): Any =
        when (value) {
            is String,
            is Boolean,
            is Byte,
            is Short,
            is Int,
            is Long,
            is Float,
            is Double,
            -> value

            is Char -> value.toString()

            is Instant -> value.toString()

            is Enum<*> -> value.name

            is List<*> -> value.map { normalizeNullableValue(it) }

            is Set<*> -> value.mapTo(LinkedHashSet()) { normalizeNullableValue(it) }

            is Map<*, *> -> normalizeNestedMap(value)

            else -> throw IllegalArgumentException(
                "Unsupported metadata value type: ${value::class.qualifiedName}",
            )
        }

    private fun normalizeNullableValue(value: Any?): Any? =
        when (value) {
            null -> null
            else -> normalizeValue(value)
        }

    private fun normalizeNestedMap(map: Map<*, *>): Map<String, Any?> =
        map.entries.associate { (key, value) ->
            require(key is String) {
                "Metadata map keys must be String, got: ${key?.let { it::class.qualifiedName }}"
            }
            key to normalizeNullableValue(value)
        }
}
