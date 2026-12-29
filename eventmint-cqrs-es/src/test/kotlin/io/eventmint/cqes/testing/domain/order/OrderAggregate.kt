/**
 * Sales order aggregate: customer reference and lifecycle (test fixture).
 */
package io.eventmint.cqes.testing.domain.order

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.types.ids.EventId
import io.eventmint.core.types.ids.Identifier
import io.eventmint.cqes.aggregate.AggregateScope
import io.eventmint.cqes.handler.AggregateHandler
import io.eventmint.cqes.handler.buildAggregateHandler
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateEventCodec
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.repository.AggregateStore
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive

internal enum class OrderStatus {
    OPEN,
    SUBMITTED,
}

internal data class OrderId(
    override val value: String,
) : Identifier {
    companion object {
        fun randomId(): OrderId = OrderId(AggregateId.randomId().value)
    }
}

internal data class Order(
    val id: OrderId,
    val customerId: String,
    val status: OrderStatus,
) : AggregateRoot

internal sealed interface OrderEvent : AggregateEvent

internal data class OrderCreated(
    val orderId: OrderId,
    val customerId: String,
    override val occurredAt: Instant = Clock.System.now(),
) : OrderEvent

internal data class OrderSubmitted(
    override val occurredAt: Instant = Clock.System.now(),
) : OrderEvent

internal object OrderAggregateType : AggregateType {
    override fun name(): String = "TestOrder"
}

internal object OrderEventCodec : AggregateEventCodec<OrderEvent> {
    override fun encode(
        event: OrderEvent,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent {
        val body = when (event) {
            is OrderCreated -> "C|${event.orderId.value}|${event.customerId}"
            is OrderSubmitted -> "S"
        }
        return EncodedEvent(
            contextId = contextId,
            id = EventId.randomId(),
            type = event::class.simpleName!!,
            occurredAt = event.occurredAt,
            payload = Json.encodeToString(JsonPrimitive.serializer(), JsonPrimitive(body)),
            metadata = "{}",
        )
    }

    override fun decode(record: PersistedEvent): OrderEvent {
        val text = Json.decodeFromString(JsonPrimitive.serializer(), record.payload).content
        val parts = text.split('|')
        return when (parts[0]) {
            "C" -> OrderCreated(
                orderId = OrderId(parts[1]),
                customerId = parts[2],
                occurredAt = record.occurredAt,
            )

            "S" -> OrderSubmitted(occurredAt = record.occurredAt)

            else -> error("Unknown order payload: $text")
        }
    }
}

internal val OrderDefinition = AggregateDefinition(
    contextId = ContextId("cqes-test-order"),
    type = OrderAggregateType,
    eventCodec = OrderEventCodec,
    create = { e ->
        val c = e as OrderCreated
        Order(id = c.orderId, customerId = c.customerId, status = OrderStatus.OPEN)
    },
    update = { root, e ->
        when (e) {
            is OrderSubmitted -> root.copy(status = OrderStatus.SUBMITTED)
            else -> root
        }
    },
)

internal typealias OrderHandler = AggregateHandler<Order, OrderEvent, OrderId>
internal typealias OrderScope = AggregateScope<Order, OrderEvent, OrderId>

internal fun orderHandler(store: AggregateStore): OrderHandler =
    buildAggregateHandler(
        store = store,
        definition = OrderDefinition,
    )
