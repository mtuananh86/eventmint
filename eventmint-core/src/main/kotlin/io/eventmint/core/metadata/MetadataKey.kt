package io.eventmint.core.metadata

import kotlinx.datetime.Instant
import kotlinx.datetime.LocalDate
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.LocalTime
import kotlin.reflect.KClass
import kotlin.time.Duration

/**
 * Typed, named key for accessing values from [Metadata] or [MutableMetadata].
 *
 * Keys encode the value type [T] at the definition site. Use these for runtime
 * contextual data such as tracing or request attributes. Setup and construction
 * values belong on [io.eventmint.core.config.ConfigKey].
 *
 * A missing metadata entry stays missing. Callers that want a substitute use
 * [Metadata.getOrDefault] or `?:` at the read site.
 *
 * Define keys as constants, one dedicated object per module or component.
 * Each factory accepts an optional [description] for documentation and tooling:
 * ```
 * object TracingKeys {
 *     val TRACE_ID = MetadataKey.ofString("traceId", "Current request trace id")
 *     val SPAN_ID  = MetadataKey.ofString("spanId", "Current request span id")
 * }
 * ```
 *
 * [withDescription] returns a copy with a replaced description. Equality is based
 * on [name] + [type] only — two keys with the same name and type are considered
 * identical regardless of [description].
 *
 * @param T value type; must be non-null.
 */
class MetadataKey<T : Any> private constructor(
    val name: String,
    val type: KClass<T>,
    val description: String = "",
) {
    /**
     * Returns a copy of this key with [description] set.
     *
     * Descriptions are used for documentation, tooling, and runtime introspection.
     * Calling this does not affect equality or runtime behaviour.
     *
     * ```
     * val TRACE_ID = MetadataKey.ofString("traceId").withDescription("Current request trace id")
     * ```
     */
    fun withDescription(description: String): MetadataKey<T> =
        MetadataKey(name, type, description)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is MetadataKey<*>) return false
        return name == other.name && type == other.type
    }

    override fun hashCode(): Int = 31 * name.hashCode() + type.hashCode()

    override fun toString(): String =
        "MetadataKey<${type.simpleName}>[$name]" +
            (if (description.isNotEmpty()) " \"$description\"" else "")

    companion object {
        /** Generic factory — use when no type-specific overload exists. */
        fun <T : Any> of(
            name: String,
            type: KClass<T>,
            description: String = "",
        ): MetadataKey<T> = MetadataKey(name, type, description)

        fun ofString(name: String, description: String = ""): MetadataKey<String> =
            of(name, String::class, description)

        fun ofInt(name: String, description: String = ""): MetadataKey<Int> =
            of(name, Int::class, description)

        fun ofLong(name: String, description: String = ""): MetadataKey<Long> =
            of(name, Long::class, description)

        fun ofDouble(name: String, description: String = ""): MetadataKey<Double> =
            of(name, Double::class, description)

        fun ofBoolean(name: String, description: String = ""): MetadataKey<Boolean> =
            of(name, Boolean::class, description)

        /**
         * Key for a `Map<String, Any>` value such as tags, labels, or extra properties.
         */
        @Suppress("UNCHECKED_CAST")
        fun ofMap(name: String, description: String = ""): MetadataKey<Map<String, Any>> =
            of(name, Map::class as KClass<Map<String, Any>>, description)

        fun ofDuration(name: String, description: String = ""): MetadataKey<Duration> =
            of(name, Duration::class, description)

        fun ofInstant(name: String, description: String = ""): MetadataKey<Instant> =
            of(name, Instant::class, description)

        fun ofLocalDate(name: String, description: String = ""): MetadataKey<LocalDate> =
            of(name, LocalDate::class, description)

        fun ofLocalDateTime(name: String, description: String = ""): MetadataKey<LocalDateTime> =
            of(name, LocalDateTime::class, description)

        fun ofLocalTime(name: String, description: String = ""): MetadataKey<LocalTime> =
            of(name, LocalTime::class, description)
    }
}
