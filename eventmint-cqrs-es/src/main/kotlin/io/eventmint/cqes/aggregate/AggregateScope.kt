package io.eventmint.cqes.aggregate

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.types.ids.Identifier
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.aggregate.BaseAggregateScope
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant

/**
 * Event-sourced aggregate mutation surface for one [io.eventmint.cqes.handler.AggregateHandler] block.
 *
 * Extends [BaseAggregateScope]. [emit] stages events; [root] folds those events in memory so later
 * decisions in the same block can read the evolving state. Persistence happens when the handler
 * block returns.
 *
 * **createMode:** `true` means create intent (no eager load); `false` means update (load at construction).
 *
 * One scope instance is confined to one handler block. It is not thread-safe.
 */
interface AggregateScope<
    AR : AggregateRoot,
    E : AggregateEvent,
    ID : Identifier,
> :
    BaseAggregateScope<AR, ID> {
    val definition: AggregateDefinition<AR, E>

    /** `true` for create intent (no aggregate load at construction); `false` for update (load at construction). */
    val createMode: Boolean

    val aggregate: Aggregate<AR, E>?

    /**
     * Persisted stream version. `0` before the first successful create persist.
     * On a buffered update scope, [version] stays at the loaded stream version until flush.
     */
    override val version: Long

    override val root: AR

    fun emit(vararg events: E): Unit =
        emit(events.toList(), EmptyEventMetadata)

    fun emit(event: E, metadata: EventMetadata): Unit =
        emit(listOf(event), metadata)

    fun emit(events: List<E>, metadata: EventMetadata)

    /**
     * Stages an audit-only fact. Audit rows do not fold into [root], do not change [version],
     * and are not dispatched to domain projectors.
     *
     * [payload] and [metadata] are JSON text. Empty metadata is `{}`.
     *
     * Use this for history that does not change aggregate state, such as login or logout.
     * The handler must be built with an [io.eventmint.core.audit.AuditStore]
     * or an adapter `auditWrite` function. Core [io.eventmint.core.audit.AuditStore.write]
     * accepts [io.eventmint.core.audit.EncodedAudit] only.
     */
    fun audit(
        type: String,
        payload: String,
        metadata: String = "{}",
        occurredAt: Instant = Clock.System.now(),
        createdBy: String? = null,
    )
}
