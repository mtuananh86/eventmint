/**
 * Aggregate model, [BusinessDefinition], [BusinessHandler] /
 * [BusinessScope] aliases, [businessHandler].
 *
 * Events are top-level types (`BusinessCreated`, …) implementing [BusinessEvent] so names stay short and domain-prefixed.
 */
package io.eventmint.cqes.testing.domain.business

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.Identifier
import io.eventmint.cqes.aggregate.AggregateScope
import io.eventmint.cqes.handler.AggregateHandler
import io.eventmint.cqes.handler.buildAggregateHandler
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.repository.AggregateStore
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant

internal data class BusinessId(
    override val value: String,
) : Identifier {
    companion object {
        /** Random id — delegates to [AggregateId.randomId]
         * so stream keys match framework conventions. */
        fun randomId(): BusinessId = BusinessId(AggregateId.randomId().value)
    }
}

internal data class Business(
    val id: BusinessId,
    val name: String,
    val bio: String = "",
    val logoImageId: String? = null,
) : AggregateRoot

internal sealed interface BusinessEvent : AggregateEvent

internal data class BusinessCreated(
    val businessId: BusinessId,
    val name: String,
    override val occurredAt: Instant = Clock.System.now(),
) : BusinessEvent

internal data class BusinessRenamed(
    val name: String,
    override val occurredAt: Instant = Clock.System.now(),
) : BusinessEvent

internal data class BusinessBioUpdated(
    val bio: String,
    override val occurredAt: Instant = Clock.System.now(),
) : BusinessEvent

internal data class BusinessLogoUpdated(
    val logoImageId: String?,
    override val occurredAt: Instant = Clock.System.now(),
) : BusinessEvent

internal object BusinessAggregateType : AggregateType {
    override fun name(): String = "TestBusiness"
}

internal val BusinessDefinition = AggregateDefinition(
    contextId = ContextId("cqes-test-business"),
    type = BusinessAggregateType,
    eventCodec = BusinessEventCodec,
    create = { e ->
        val c = e as BusinessCreated
        Business(id = c.businessId, name = c.name)
    },
    update = { root, e ->
        when (e) {
            is BusinessRenamed -> root.copy(name = e.name)
            is BusinessBioUpdated -> root.copy(bio = e.bio)
            is BusinessLogoUpdated -> root.copy(logoImageId = e.logoImageId)
            else -> root
        }
    },
)

internal typealias BusinessHandler = AggregateHandler<Business, BusinessEvent, BusinessId>

internal typealias BusinessScope = AggregateScope<Business, BusinessEvent, BusinessId>

internal fun businessHandler(store: AggregateStore): BusinessHandler =
    buildAggregateHandler(
        store = store,
        definition = BusinessDefinition,
    )
