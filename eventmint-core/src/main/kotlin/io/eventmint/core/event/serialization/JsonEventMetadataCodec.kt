package io.eventmint.core.event.serialization

import io.eventmint.core.event.EMPTY_JSON_OBJECT
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventMetadataCodec
import io.eventmint.core.event.MapEventMetadata
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.serializer

/**
 * Default JSON codec for [EmptyEventMetadata], [MapEventMetadata], and `@Serializable` metadata classes.
 *
 * Decode of a JSON object returns [MapEventMetadata] unless a concrete [metadataClass] is configured.
 */
class JsonEventMetadataCodec(
    private val json: Json = EventJson,
    private val metadataClass: Class<out EventMetadata>? = null,
) : EventMetadataCodec {
    override fun encode(metadata: EventMetadata): String =
        when (metadata) {
            is EmptyEventMetadata -> {
                EMPTY_JSON_OBJECT
            }

            is MapEventMetadata -> {
                json.encodeToString(JsonObject.serializer(), metadata.values.toJsonObject())
            }

            else -> {
                json.encodeToString(metadataSerializer(metadata.javaClass), metadata)
            }
        }

    override fun decode(jsonText: String): EventMetadata {
        if (jsonText.isBlank() || jsonText == EMPTY_JSON_OBJECT) {
            return EmptyEventMetadata
        }
        val target = metadataClass
        if (target != null && target != MapEventMetadata::class.java) {
            return json.decodeFromString(metadataSerializer(target), jsonText)
        }
        val values = json.parseToJsonElement(jsonText).jsonObject.toAnyMap()
        return if (values.isEmpty()) EmptyEventMetadata else MapEventMetadata(values)
    }
}

@Suppress("UNCHECKED_CAST")
private fun metadataSerializer(metadataClass: Class<out EventMetadata>): KSerializer<EventMetadata> =
    serializer(metadataClass) as KSerializer<EventMetadata>

private fun Map<String, Any?>.toJsonObject(): JsonObject =
    JsonObject(mapValues { (_, value) -> value.toJsonElement() })

private fun Any?.toJsonElement(): JsonElement =
    when (this) {
        null -> {
            JsonNull
        }

        is Boolean -> {
            JsonPrimitive(this)
        }

        is Number -> {
            JsonPrimitive(this)
        }

        is String -> {
            JsonPrimitive(this)
        }

        is Map<*, *> -> {
            JsonObject(
                entries.associate { (key, value) ->
                    require(key is String) { "Metadata map keys must be String" }
                    key to value.toJsonElement()
                },
            )
        }

        is Iterable<*> -> {
            JsonArray(map { it.toJsonElement() })
        }

        else -> {
            JsonPrimitive(toString())
        }
    }

private fun JsonObject.toAnyMap(): Map<String, Any?> =
    mapValues { (_, value) -> value.toAnyValue() }

private fun JsonElement.toAnyValue(): Any? =
    when (this) {
        is JsonNull -> null
        is JsonPrimitive -> booleanOrNull ?: longOrNull ?: doubleOrNull ?: contentOrNull
        is JsonObject -> toAnyMap()
        is JsonArray -> map { it.toAnyValue() }
    }
