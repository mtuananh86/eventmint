package io.eventmint.core.config

import kotlinx.datetime.Instant
import kotlinx.datetime.LocalDate
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.LocalTime
import kotlin.reflect.KClass
import kotlin.time.Duration

/**
 * Typed, named key for accessing values from a [Config].
 *
 * Use these keys for construction and setup values. Runtime contextual data
 * uses [io.eventmint.core.metadata.MetadataKey].
 *
 * Keys encode the value type [T] at the definition site, providing compile-time
 * safety at every access point with no casting boilerplate.
 *
 * Define keys as constants, one dedicated object per module or component:
 * ```
 * object ServerKeys {
 *     val HOST    = ConfigKey.ofString("host", "localhost")
 *         .withDescription("Hostname or IP address of the target server")
 *     val PORT    = ConfigKey.ofInt("port", 8080)
 *         .withDescription("TCP port the server listens on")
 *     val TIMEOUT = ConfigKey.ofDuration("timeout", 30.seconds)
 *         .withDescription("Maximum time to wait for a server response")
 * }
 * ```
 *
 * Equality is based on [name] + [type] only — two keys with the same name and type
 * are considered identical regardless of their [defaultValue] or [description].
 *
 * @param T value type; must be non-null.
 */
class ConfigKey<T : Any> private constructor(
    val name: String,
    val type: KClass<T>,
    val defaultValue: T? = null,
    val description: String = "",
) {
    fun hasDefault(): Boolean = defaultValue != null

    /**
     * Returns a copy of this key with [description] set.
     *
     * Descriptions are used for documentation, tooling, and runtime introspection.
     * Calling this does not affect equality or runtime behaviour.
     *
     * ```
     * val HOST = ConfigKey.ofString("host").withDescription("Target server hostname")
     * ```
     */
    fun withDescription(description: String): ConfigKey<T> =
        ConfigKey(name, type, defaultValue, description)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ConfigKey<*>) return false
        return name == other.name && type == other.type
    }

    override fun hashCode(): Int = 31 * name.hashCode() + type.hashCode()

    override fun toString(): String =
        "ConfigKey<${type.simpleName}>[$name]" +
            (if (defaultValue != null) "=$defaultValue" else "") +
            (if (description.isNotEmpty()) " \"$description\"" else "")

    companion object {
        /** Generic factory — use when no type-specific overload exists. */
        fun <T : Any> of(name: String, type: KClass<T>, defaultValue: T? = null): ConfigKey<T> =
            ConfigKey(name, type, defaultValue)

        // ── Primitives ────────────────────────────────────────────────────────

        fun ofString(name: String, defaultValue: String? = null): ConfigKey<String> =
            of(name, String::class, defaultValue)

        fun ofInt(name: String, defaultValue: Int? = null): ConfigKey<Int> =
            of(name, Int::class, defaultValue)

        fun ofLong(name: String, defaultValue: Long? = null): ConfigKey<Long> =
            of(name, Long::class, defaultValue)

        fun ofDouble(name: String, defaultValue: Double? = null): ConfigKey<Double> =
            of(name, Double::class, defaultValue)

        fun ofBoolean(name: String, defaultValue: Boolean? = null): ConfigKey<Boolean> =
            of(name, Boolean::class, defaultValue)

        // ── Nested config & raw map ───────────────────────────────────────────

        /**
         * Key for a nested [Config] section — for well-structured sub-sections
         * with their own typed keys.
         *
         * ```
         * val config = Config.build {
         *     AppKeys.SERVER to Config.build {
         *         ServerKeys.HOST to "localhost"
         *         ServerKeys.PORT to 9090
         *     }
         *     // or with group shorthand:
         *     group(AppKeys.SERVER) {
         *         ServerKeys.HOST to "localhost"
         *         ServerKeys.PORT to 9090
         *     }
         * }
         * val host = config.require(AppKeys.SERVER)[ServerKeys.HOST]
         * ```
         *
         * String coercion is not supported; YAML maps are automatically coerced to [Config].
         */
        fun ofConfig(name: String, defaultValue: Config? = null): ConfigKey<Config> =
            of(name, Config::class, defaultValue)

        /**
         * Key for an untyped `Map<String, Any>` section — for dynamic or schema-less
         * nested data (tags, labels, extra properties loaded from YAML).
         *
         * Stored [Config] values are automatically converted to a map via [Config.toMap].
         */
        @Suppress("UNCHECKED_CAST")
        fun ofMap(name: String, defaultValue: Map<String, Any>? = null): ConfigKey<Map<String, Any>> =
            of(name, Map::class as KClass<Map<String, Any>>, defaultValue)

        // ── Time & date ───────────────────────────────────────────────────────

        /**
         * Key for [Duration] values — supports Kotlin duration literals at the call site:
         * `TIMEOUT to 30.seconds`, `TTL to 5.minutes`.
         *
         * String coercion accepts Kotlin's own format: `"30s"`, `"5m"`, `"1h 30m"`,
         * and ISO 8601: `"PT30S"`, `"PT5M"`.
         */
        fun ofDuration(name: String, defaultValue: Duration? = null): ConfigKey<Duration> =
            of(name, Duration::class, defaultValue)

        /**
         * Key for [Instant] (UTC timestamp) values.
         * String coercion accepts ISO 8601: `"2024-01-15T10:30:00Z"`.
         */
        fun ofInstant(name: String, defaultValue: Instant? = null): ConfigKey<Instant> =
            of(name, Instant::class, defaultValue)

        /**
         * Key for [LocalDate] values (date without time or timezone).
         * String coercion accepts ISO 8601: `"2024-01-15"`.
         */
        fun ofLocalDate(name: String, defaultValue: LocalDate? = null): ConfigKey<LocalDate> =
            of(name, LocalDate::class, defaultValue)

        /**
         * Key for [LocalDateTime] values (date + time, no timezone).
         * String coercion accepts ISO 8601: `"2024-01-15T10:30:00"`.
         */
        fun ofLocalDateTime(name: String, defaultValue: LocalDateTime? = null): ConfigKey<LocalDateTime> =
            of(name, LocalDateTime::class, defaultValue)

        /**
         * Key for [LocalTime] values (time of day, no date or timezone).
         * String coercion accepts ISO 8601: `"10:30:00"`.
         */
        fun ofLocalTime(name: String, defaultValue: LocalTime? = null): ConfigKey<LocalTime> =
            of(name, LocalTime::class, defaultValue)
    }
}
