package io.eventmint.core.config

/**
 * Immutable, type-safe key-value configuration store.
 *
 * Values are stored as `Any` internally; typed access is enforced at read time
 * through [ConfigKey], with automatic coercion for common numeric and string conversions.
 *
 * Use this for static configuration that is set once and never changed — e.g.
 * [io.eventmint.core.context.ContextDefinition.config].
 * Assemble values with [Config.build] or [Config.fromMap], then publish the
 * immutable result. Runtime contextual data such as command tracing belongs on
 * [io.eventmint.core.metadata.MutableMetadata].
 *
 * ### Creating
 * ```
 * // Infix style — most fluent, one entry per line (no commas needed)
 * val config = Config.build {
 *     MyKeys.REGION    to "us-east-1"
 *     MyKeys.TIMEOUT   to 30.seconds
 *     MyKeys.STARTED   to Clock.System.now()
 * }
 *
 * // Nested config via infix
 * val config = Config.build {
 *     AppKeys.NAME   to "myapp"
 *     AppKeys.SERVER to Config.build {
 *         ServerKeys.HOST to "localhost"
 *         ServerKeys.PORT to 9090
 *     }
 *     AppKeys.TAGS to mapOf("env" to "prod", "region" to "us-east-1")
 * }
 *
 * // Nested config via group shorthand (equivalent to above)
 * val config = Config.build {
 *     AppKeys.NAME to "myapp"
 *     group(AppKeys.SERVER) {
 *         ServerKeys.HOST to "localhost"
 *         ServerKeys.PORT to 9090
 *     }
 * }
 *
 * // From a raw map (e.g. loaded from YAML — nested maps become nested Config on access)
 * val config = Config.fromMap(yamlMap)
 * ```
 *
 * ### Reading
 * ```
 * val region: String? = config[MyKeys.REGION]
 * val timeout: Long   = config.require(MyKeys.TIMEOUT_MS)
 * val batch:  Int     = config.getOrDefault(MyKeys.BATCH_SIZE, 100)
 * ```
 *
 * ### Non-destructive modification
 * ```
 * val updated = config.with(MyKeys.REGION, "eu-west-1")
 * val merged  = config.merge(otherConfig)      // other's values win on conflicts
 * ```
 *
 * ### Converting
 * ```
 * val raw: Map<String, Any> = config.toMap()
 * ```
 */
class Config private constructor(
    private val entries: Map<String, Any>,
) {
    // ── Read ─────────────────────────────────────────────────────────────────

    /**
     * Returns the value for [key], coercing the stored type if needed,
     * or the key's declared [ConfigKey.defaultValue] if no entry is present.
     * Returns `null` when neither an entry nor a default exists.
     */
    operator fun <T : Any> get(key: ConfigKey<T>): T? {
        val raw = entries[key.name] ?: return key.defaultValue
        return coerceValue(key, raw)
    }

    /**
     * Returns the value for [key]; throws [IllegalStateException] if absent
     * and the key has no declared default.
     */
    fun <T : Any> require(key: ConfigKey<T>): T =
        get(key) ?: error("Required config key '${key.name}' is missing and has no default")

    /** Returns the value for [key], or [fallback] when absent (ignores key's own default). */
    fun <T : Any> getOrDefault(key: ConfigKey<T>, fallback: T): T = get(key) ?: fallback

    /** Returns `true` if an explicit value for [key] is stored (key defaults are ignored). */
    fun has(key: ConfigKey<*>): Boolean = key.name in entries

    // ── Convert ───────────────────────────────────────────────────────────────

    /**
     * Returns an unmodifiable `Map<String, Any>` snapshot of all entries.
     *
     * Nested [Config] values are recursively converted to maps so the result
     * is a plain tree — safe for serialization, logging, and YAML round-trips.
     */
    fun toMap(): Map<String, Any> = entries.mapValues { (_, v) -> flattenValue(v) }

    // ── Non-destructive modification ──────────────────────────────────────────

    /** Returns a new [Config] with [key] set to [value]. */
    fun <T : Any> with(key: ConfigKey<T>, value: T): Config {
        val next = LinkedHashMap(entries)
        next[key.name] = value
        return Config(next)
    }

    /**
     * Returns a new [Config] merging this and [other].
     * [other]'s values win on key conflicts.
     */
    fun merge(other: Config): Config {
        val next = LinkedHashMap(entries)
        next.putAll(other.entries)
        return Config(next)
    }

    // ── Misc ─────────────────────────────────────────────────────────────────

    fun isEmpty(): Boolean = entries.isEmpty()

    fun size(): Int = entries.size

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Config) return false
        return entries == other.entries
    }

    override fun hashCode(): Int = entries.hashCode()

    override fun toString(): String = "Config$entries"

    // ── Factories ─────────────────────────────────────────────────────────────

    companion object {
        val EMPTY: Config = Config(emptyMap())

        fun empty(): Config = EMPTY

        /**
         * Creates a [Config] from a raw [String] → [Any] map.
         * Intended for YAML loaders and serialization adapters.
         */
        fun fromMap(map: Map<String, Any>): Config = Config(LinkedHashMap(map))

        /** Builder DSL. */
        fun build(block: ConfigBuilder.() -> Unit): Config =
            ConfigBuilder().apply(block).build()
    }
}

// ── Builder ───────────────────────────────────────────────────────────────────

class ConfigBuilder internal constructor() {
    private val entries = LinkedHashMap<String, Any>()

    /**
     * Infix entry syntax — the primary way to populate a [Config] block.
     *
     * Defined as a **member extension** on [ConfigBuilder] so it takes precedence
     * over the stdlib `Any.to` when the receiver is a [ConfigKey], giving full
     * type safety: `REGION to "us-east-1"` only compiles when the value matches
     * the key's declared type [T].
     *
     * ```
     * val config = Config.build {
     *     MyKeys.REGION  to "us-east-1"
     *     MyKeys.TIMEOUT to 30.seconds
     *     MyKeys.STARTED to Clock.System.now()
     * }
     * ```
     *
     * Note: Kotlin uses newlines as statement separators inside lambda bodies —
     * no commas between entries are needed or valid.
     */
    infix fun <T : Any> ConfigKey<T>.to(value: T) {
        entries[name] = value
    }

    /** Explicit set — equivalent to the infix [to], useful when key is a local variable. */
    fun <T : Any> set(key: ConfigKey<T>, value: T): ConfigBuilder = apply {
        entries[key.name] = value
    }

    /** Sets a raw value by name — for YAML loaders or reflection-based code. */
    fun setRaw(name: String, value: Any): ConfigBuilder = apply {
        entries[name] = value
    }

    /**
     * Registers a nested [Config] section under [key] using the same builder DSL.
     *
     * Shorthand for `key to Config.build { ... }` that reads more naturally for
     * structured sub-sections.
     *
     * ```
     * val config = Config.build {
     *     AppKeys.NAME to "myapp"
     *     group(AppKeys.SERVER) {
     *         ServerKeys.HOST to "localhost"
     *         ServerKeys.PORT to 9090
     *     }
     * }
     * ```
     */
    fun group(key: ConfigKey<Config>, block: ConfigBuilder.() -> Unit): ConfigBuilder = apply {
        entries[key.name] = Config.build(block)
    }

    fun build(): Config = Config.fromMap(entries)
}
