package io.eventmint.core.event.serialization

import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventMetadataCodec
import kotlinx.serialization.json.Json

/** Default kotlinx JSON [EventSerializer]. */
fun buildEventSerializer(json: Json = EventJson): EventSerializer =
    JsonEventSerializer(json)

/** Default kotlinx JSON [EventMetadataCodec] for map-backed, empty, and `@Serializable` metadata. */
fun buildEventMetadataCodec(
    json: Json = EventJson,
    metadataClass: Class<out EventMetadata>? = null,
): EventMetadataCodec =
    JsonEventMetadataCodec(json, metadataClass)
