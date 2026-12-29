package io.eventmint.core.event.serialization

import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventMetadataCodec
import kotlinx.serialization.json.Json

/** Default kotlinx JSON [EventSerde]. */
fun buildEventSerde(json: Json = EventJson): EventSerde =
    JsonEventSerde(json)

/** Default kotlinx JSON [EventMetadataCodec] for map-backed, empty, and `@Serializable` metadata. */
fun buildEventMetadataCodec(
    json: Json = EventJson,
    metadataClass: Class<out EventMetadata>? = null,
): EventMetadataCodec =
    JsonEventMetadataCodec(json, metadataClass)
