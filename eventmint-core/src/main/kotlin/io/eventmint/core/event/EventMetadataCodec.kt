package io.eventmint.core.event

/**
 * Encodes and decodes [EventMetadata] to the JSON stored on persisted event and audit rows.
 *
 * Configure one codec at startup. Applications with a custom metadata class supply a codec
 * for that class. Decode returns [EventMetadata]; the application casts to its own type.
 */
interface EventMetadataCodec {
    fun encode(metadata: EventMetadata): String

    fun decode(jsonText: String): EventMetadata
}
