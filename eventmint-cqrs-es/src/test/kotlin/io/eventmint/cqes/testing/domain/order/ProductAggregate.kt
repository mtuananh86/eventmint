/**
 * Product catalog aggregate: SKU, display name, unit price (test fixture).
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

internal data class ProductId(
    override val value: String,
) : Identifier {
    companion object {
        fun randomId(): ProductId = ProductId(AggregateId.randomId().value)
    }
}

internal data class Product(
    val id: ProductId,
    val sku: String,
    val name: String,
    val unitPriceCents: Int,
) : AggregateRoot

internal sealed interface ProductEvent : AggregateEvent

internal data class ProductCreated(
    val productId: ProductId,
    val sku: String,
    val name: String,
    val unitPriceCents: Int,
    override val occurredAt: Instant = Clock.System.now(),
) : ProductEvent

internal data class ProductRenamed(
    val name: String,
    override val occurredAt: Instant = Clock.System.now(),
) : ProductEvent

internal data class ProductPriceChanged(
    val unitPriceCents: Int,
    override val occurredAt: Instant = Clock.System.now(),
) : ProductEvent

internal object ProductAggregateType : AggregateType {
    override fun name(): String = "TestProduct"
}

internal object ProductEventCodec : AggregateEventCodec<ProductEvent> {
    override fun encode(
        event: ProductEvent,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent {
        val body = when (event) {
            is ProductCreated -> "C|${event.productId.value}|${event.sku}|${event.name}|${event.unitPriceCents}"
            is ProductRenamed -> "R|${event.name}"
            is ProductPriceChanged -> "P|${event.unitPriceCents}"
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

    override fun decode(record: PersistedEvent): ProductEvent {
        val text = Json.decodeFromString(JsonPrimitive.serializer(), record.payload).content
        val parts = text.split('|')
        return when (parts[0]) {
            "C" -> ProductCreated(
                productId = ProductId(parts[1]),
                sku = parts[2],
                name = parts[3],
                unitPriceCents = parts[4].toInt(),
                occurredAt = record.occurredAt,
            )

            "R" -> ProductRenamed(name = parts[1], occurredAt = record.occurredAt)

            "P" -> ProductPriceChanged(unitPriceCents = parts[1].toInt(), occurredAt = record.occurredAt)

            else -> error("Unknown product payload: $text")
        }
    }
}

internal val ProductDefinition = AggregateDefinition(
    contextId = ContextId("cqes-test-product"),
    type = ProductAggregateType,
    eventCodec = ProductEventCodec,
    create = { e ->
        val c = e as ProductCreated
        Product(id = c.productId, sku = c.sku, name = c.name, unitPriceCents = c.unitPriceCents)
    },
    update = { root, e ->
        when (e) {
            is ProductRenamed -> root.copy(name = e.name)
            is ProductPriceChanged -> root.copy(unitPriceCents = e.unitPriceCents)
            else -> root
        }
    },
)

internal typealias ProductHandler = AggregateHandler<Product, ProductEvent, ProductId>
internal typealias ProductScope = AggregateScope<Product, ProductEvent, ProductId>

internal fun productHandler(store: AggregateStore): ProductHandler =
    buildAggregateHandler(
        store = store,
        definition = ProductDefinition,
    )
