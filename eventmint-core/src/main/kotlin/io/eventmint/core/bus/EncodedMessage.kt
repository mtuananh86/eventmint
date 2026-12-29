package io.eventmint.core.bus

/**
 * Wire-level encoded message: bytes plus logical headers for the transport layer.
 *
 * **Equality:** [payload] is a [ByteArray]. Kotlin’s `data class` [equals] uses **reference**
 * equality for `ByteArray`, not byte-by-byte comparison. Treat this type as a transport
 * container only; do not rely on `data class` equality for comparing encoded payloads.
 *
 * @property destination Encoded destination (same string as [EventMessage.destination]).
 * @property key Optional key hint after encoding.
 * @property payload Encoded body bytes.
 * @property headers Wire-level or logical headers attached for decoding or routing.
 */
data class EncodedMessage(
    val destination: String,
    val key: String? = null,
    val payload: ByteArray,
    val headers: Map<String, String> = emptyMap(),
)
