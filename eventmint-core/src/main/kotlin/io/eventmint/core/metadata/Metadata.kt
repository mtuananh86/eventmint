package io.eventmint.core.metadata

/**
 * Immutable, type-safe key-value store for runtime contextual data.
 *
 * Use this for request or invocation attributes that are known when a context is
 * created and then read later. Command handling that accumulates entries after
 * construction should use [MutableMetadata].
 *
 * Component setup and construction values belong on [io.eventmint.core.config.Config].
 * Persisted event envelopes belong on [io.eventmint.core.event.EventMetadata].
 *
 * ### Creating
 * ```
 * val metadata = Metadata.build {
 *     TracingKeys.TRACE_ID to "abc-123"
 *     TracingKeys.SAMPLED  to true
 * }
 * val metadata = Metadata.fromMap(existingMap)
 * ```
 *
 * ### Reading
 * ```
 * val traceId: String? = metadata[TracingKeys.TRACE_ID]
 * val sampled: Boolean = metadata.require(TracingKeys.SAMPLED)
 * ```
 *
 * ### Converting
 * ```
 * val raw: Map<String, Any> = metadata.toMap()
 * val mutable: MutableMetadata = metadata.toMutable()
 * ```
 */
class Metadata private constructor(
    private val entries: Map<String, Any>,
) {
    /**
     * Returns the value for [key], coercing the stored type if needed.
     * Returns `null` when no entry is present.
     */
    operator fun <T : Any> get(key: MetadataKey<T>): T? {
        val raw = entries[key.name] ?: return null
        return coerceMetadataValue(key, raw)
    }

    /** Returns the value for [key]; throws [IllegalStateException] if absent. */
    fun <T : Any> require(key: MetadataKey<T>): T =
        get(key) ?: error("Required metadata key '${key.name}' is missing")

    /** Returns the value for [key], or [fallback] when absent. */
    fun <T : Any> getOrDefault(key: MetadataKey<T>, fallback: T): T = get(key) ?: fallback

    /** Returns `true` if a value for [key] is stored. */
    fun has(key: MetadataKey<*>): Boolean = key.name in entries

    /** Returns an unmodifiable `Map<String, Any>` snapshot of all entries. */
    fun toMap(): Map<String, Any> = LinkedHashMap(entries)

    /** Returns a [MutableMetadata] pre-populated with all entries from this [Metadata]. */
    fun toMutable(): MutableMetadata = MutableMetadata.fromMap(entries)

    /** Returns a new [Metadata] with [key] set to [value]. */
    fun <T : Any> with(key: MetadataKey<T>, value: T): Metadata {
        val next = LinkedHashMap(entries)
        next[key.name] = value
        return Metadata(next)
    }

    /**
     * Returns a new [Metadata] merging this and [other].
     * [other]'s values win on key conflicts.
     */
    fun merge(other: Metadata): Metadata {
        val next = LinkedHashMap(entries)
        next.putAll(other.entries)
        return Metadata(next)
    }

    fun isEmpty(): Boolean = entries.isEmpty()

    fun size(): Int = entries.size

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Metadata) return false
        return entries == other.entries
    }

    override fun hashCode(): Int = entries.hashCode()

    override fun toString(): String = "Metadata$entries"

    companion object {
        val EMPTY: Metadata = Metadata(emptyMap())

        fun empty(): Metadata = EMPTY

        /** Creates [Metadata] from a raw [String] → [Any] map. */
        fun fromMap(map: Map<String, Any>): Metadata = Metadata(LinkedHashMap(map))

        /** Builder DSL. */
        fun build(block: MetadataBuilder.() -> Unit): Metadata =
            MetadataBuilder().apply(block).build()
    }
}

class MetadataBuilder internal constructor() {
    private val entries = LinkedHashMap<String, Any>()

    /**
     * Infix entry syntax for a [Metadata] block.
     *
     * Defined as a **member extension** on [MetadataBuilder] so it takes precedence
     * over the stdlib `Any.to` when the receiver is a [MetadataKey].
     */
    infix fun <T : Any> MetadataKey<T>.to(value: T) {
        entries[name] = value
    }

    /** Explicit set — equivalent to the infix [to]. */
    fun <T : Any> set(key: MetadataKey<T>, value: T): MetadataBuilder = apply {
        entries[key.name] = value
    }

    /** Sets a raw value by name — for generic tooling or interop. */
    fun setRaw(name: String, value: Any): MetadataBuilder = apply {
        entries[name] = value
    }

    fun build(): Metadata = Metadata.fromMap(entries)
}
