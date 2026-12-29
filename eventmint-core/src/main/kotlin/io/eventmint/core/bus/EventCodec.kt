package io.eventmint.core.bus

/**
 * Codec boundary between application [EventMessage] values and wire [EncodedMessage] values.
 *
 * **Typing:** [decode] returns [EventMessage]`<`[Any]`>` because many codecs only recover
 * runtime payload shapes. Higher-level modules may wrap, cast, or map to stronger types.
 */
interface EventCodec {
    fun encode(message: EventMessage<*>): EncodedMessage

    fun decode(message: EncodedMessage): EventMessage<Any>
}
