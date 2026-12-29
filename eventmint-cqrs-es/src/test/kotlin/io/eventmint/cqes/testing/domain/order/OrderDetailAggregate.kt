/**
 * Order line aggregate: one stream per line, references parent order and product (test fixture).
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

internal data class OrderDetailId(
    override val value: String,
) : Identifier {
    companion object {
        fun randomId(): OrderDetailId = OrderDetailId(AggregateId.randomId().value)
    }
}

internal data class OrderDetail(
    val id: OrderDetailId,
    val orderId: OrderId,
    val productId: ProductId,
    val quantity: Int,
    val unitPriceCents: Int,
) : AggregateRoot

internal sealed interface OrderDetailEvent : AggregateEvent

internal data class OrderDetailCreated(
    val detailId: OrderDetailId,
    val orderId: OrderId,
    val productId: ProductId,
    val quantity: Int,
    val unitPriceCents: Int,
    override val occurredAt: Instant = Clock.System.now(),
) : OrderDetailEvent

internal data class OrderDetailQuantityChanged(
    val quantity: Int,
    override val occurredAt: Instant = Clock.System.now(),
) : OrderDetailEvent

internal object OrderDetailAggregateType : AggregateType {
    override fun name(): String = "TestOrderDetail"
}

internal object OrderDetailEventCodec : AggregateEventCodec<OrderDetailEvent> {
    override fun encode(
        event: OrderDetailEvent,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent {
        val body = when (event) {
            is OrderDetailCreated -> {
                "C|${event.detailId.value}" +
                    "|${event.orderId.value}" +
                    "|${event.productId.value}" +
                    "|${event.quantity}" +
                    "|${event.unitPriceCents}"
            }

            is OrderDetailQuantityChanged -> {
                "Q|${event.quantity}"
            }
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

    override fun decode(record: PersistedEvent): OrderDetailEvent {
        val text = Json.decodeFromString(JsonPrimitive.serializer(), record.payload).content
        val parts = text.split('|')
        return when (parts[0]) {
            "C" -> OrderDetailCreated(
                detailId = OrderDetailId(parts[1]),
                orderId = OrderId(parts[2]),
                productId = ProductId(parts[3]),
                quantity = parts[4].toInt(),
                unitPriceCents = parts[5].toInt(),
                occurredAt = record.occurredAt,
            )

            "Q" -> OrderDetailQuantityChanged(quantity = parts[1].toInt(), occurredAt = record.occurredAt)

            else -> error("Unknown order detail payload: $text")
        }
    }
}

internal val OrderDetailDefinition = AggregateDefinition(
    contextId = ContextId("cqes-test-order-detail"),
    type = OrderDetailAggregateType,
    eventCodec = OrderDetailEventCodec,
    create = { e ->
        val c = e as OrderDetailCreated
        OrderDetail(
            id = c.detailId,
            orderId = c.orderId,
            productId = c.productId,
            quantity = c.quantity,
            unitPriceCents = c.unitPriceCents,
        )
    },
    update = { root, e ->
        when (e) {
            is OrderDetailQuantityChanged -> root.copy(quantity = e.quantity)
            else -> root
        }
    },
)

internal typealias OrderDetailHandler = AggregateHandler<OrderDetail, OrderDetailEvent, OrderDetailId>
internal typealias OrderDetailScope = AggregateScope<OrderDetail, OrderDetailEvent, OrderDetailId>

internal fun orderDetailHandler(store: AggregateStore): OrderDetailHandler =
    buildAggregateHandler(
        store = store,
        definition = OrderDetailDefinition,
    )
