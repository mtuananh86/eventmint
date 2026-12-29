package io.eventmint.core.bus

import java.nio.charset.StandardCharsets

/**
 * Minimal test [EventCodec]: [String] payloads only, type carried in [EncodedMessage.headers].
 */
class StringUtf8TestCodec : EventCodec {
    override fun encode(message: EventMessage<*>): EncodedMessage {
        val payload = message.payload as? String ?: error("StringUtf8TestCodec only supports String payloads")
        val headers =
            message.headers + mapOf(
                HEADER_EVENT_TYPE to message.type,
                HEADER_EVENT_ID to message.id,
            )
        return EncodedMessage(
            destination = message.destination,
            key = message.key,
            payload = payload.toByteArray(StandardCharsets.UTF_8),
            headers = headers,
        )
    }

    override fun decode(message: EncodedMessage): EventMessage<Any> {
        val type =
            message.headers[HEADER_EVENT_TYPE]
                ?: error("Missing header $HEADER_EVENT_TYPE")
        val id = message.headers[HEADER_EVENT_ID] ?: error("Missing header $HEADER_EVENT_ID")
        val text = String(message.payload, StandardCharsets.UTF_8)
        val logicalHeaders = message.headers - HEADER_EVENT_TYPE - HEADER_EVENT_ID
        return EventMessage(
            id = id,
            type = type,
            destination = message.destination,
            key = message.key,
            payload = text,
            headers = logicalHeaders,
        )
    }

    companion object {
        const val HEADER_EVENT_TYPE: String = "ef-event-type"
        const val HEADER_EVENT_ID: String = "ef-event-id"
    }
}
