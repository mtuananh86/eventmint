package io.eventmint.core.metadata

/**
 * Mutable, type-safe key-value store for runtime contextual data.
 *
 * Use this when entries are added after construction — for example tracing values
 * written while handling a command. Command context metadata uses this type.
 *
 * Setup and construction values belong on [io.eventmint.core.config.Config].
 * Persisted event envelopes belong on [io.eventmint.core.event.EventMetadata].
 *
 * All read semantics (coercion, [require]) match [Metadata].
 * Mutation is exposed via [set] (`operator []=` syntax) and [setRaw].
 *
 * ### Creating
 * ```
 * val metadata = MutableMetadata.empty()
 * val metadata = MutableMetadata.fromMap(existingMap)
 * val metadata = snapshot.toMutable()
 * ```
 *
 * ### Reading
 * ```
 * val traceId: String? = metadata[TracingKeys.TRACE_ID]
 * val spanId:  String  = metadata.require(TracingKeys.SPAN_ID)
 * ```
 *
 * ### Writing
 * ```
 * metadata[TracingKeys.TRACE_ID] = "abc-123"
 * metadata.setRaw("custom", someObject)
 * ```
 *
 * ### Converting
 * ```
 * val raw: Map<String, Any> = metadata.toMap()
 * val frozen: Metadata      = metadata.toMetadata()
 * ```
 */
class MutableMetadata private constructor(
    private val entries: LinkedHashMap<String, Any>,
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

    /**
     * Stores [value] under [key].
     *
     * Enables bracket-assignment syntax:
     * ```
     * metadata[TracingKeys.TRACE_ID] = "abc-123"
     * ```
     */
    operator fun <T : Any> set(key: MetadataKey<T>, value: T) {
        entries[key.name] = value
    }

    /** Stores a raw value by name — for generic tooling or interop. */
    fun setRaw(name: String, value: Any): MutableMetadata = apply {
        entries[name] = value
    }

    /** Removes the entry for [key]; a no-op if the key is absent. */
    fun remove(key: MetadataKey<*>): MutableMetadata = apply {
        entries.remove(key.name)
    }

    /**
     * Merges all entries from [other] into this bag in-place.
     * [other]'s values win on key conflicts.
     */
    fun merge(other: Metadata): MutableMetadata = apply {
        entries.putAll(other.toMap())
    }

    /** Returns an unmodifiable `Map<String, Any>` snapshot of all entries. */
    fun toMap(): Map<String, Any> = LinkedHashMap(entries)

    /** Returns an immutable [Metadata] snapshot of the current state. */
    fun toMetadata(): Metadata = Metadata.fromMap(entries)

    fun isEmpty(): Boolean = entries.isEmpty()

    fun size(): Int = entries.size

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is MutableMetadata) return false
        return entries == other.entries
    }

    override fun hashCode(): Int = entries.hashCode()

    override fun toString(): String = "MutableMetadata$entries"

    companion object {
        fun empty(): MutableMetadata = MutableMetadata(LinkedHashMap())

        /**
         * Creates [MutableMetadata] pre-populated from a raw [String] → [Any] map.
         * Intended for request adapters and test setup.
         */
        fun fromMap(map: Map<String, Any>): MutableMetadata = MutableMetadata(LinkedHashMap(map))
    }
}
