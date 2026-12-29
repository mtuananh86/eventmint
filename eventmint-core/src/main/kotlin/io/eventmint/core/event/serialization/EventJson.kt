package io.eventmint.core.event.serialization

import kotlinx.datetime.Instant
import kotlinx.datetime.serializers.InstantIso8601Serializer
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.contextual

/**
 * Default JSON rules for event and audit payloads, aligned with kapi `eventJson`.
 *
 * [Instant] fields on `@Serializable` events should be `@Contextual`, or the type can
 * register [InstantIso8601Serializer] itself.
 */
@OptIn(ExperimentalSerializationApi::class)
val EventJson: Json =
    Json {
        allowTrailingComma = true
        ignoreUnknownKeys = true
        encodeDefaults = true
        coerceInputValues = true
        isLenient = true
        classDiscriminator = "type"
        serializersModule =
            SerializersModule {
                contextual(Instant::class, InstantIso8601Serializer)
            }
    }
