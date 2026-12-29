package io.eventmint.cqes.handler

import io.eventmint.core.audit.AuditStore
import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.retry.RetryExecutor
import io.eventmint.core.retry.SimpleRetryExecutor
import io.eventmint.core.types.ids.Identifier
import io.eventmint.cqes.aggregate.MutableAggregateScope
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.repository.AggregateStore

/**
 * Standalone aggregate executor backed by an [AggregateStore] and [AggregateDefinition].
 *
 * [create] and [update] open one buffered scope, load the aggregate once for updates,
 * stage every [MutableAggregateScope.emit] and [MutableAggregateScope.audit], fold
 * [MutableAggregateScope.root] in memory, and persist when the block returns.
 * Audit rows are written after domain events and do not change stream version.
 *
 * Build with [buildAggregateHandler].
 */
interface AggregateHandler<AR : AggregateRoot, E : AggregateEvent, ID : Identifier> {
    val definition: AggregateDefinition<AR, E>

    fun load(id: ID): Aggregate<AR, E>

    fun find(id: ID): Aggregate<AR, E>?

    /**
     * Because [options] defaults, a two-argument call `create(id) { … }` selects this member (not an extension):
     * use [AggregateExecutionResult.value] when you only need the block result `R`.
     */
    fun <R> create(
        id: ID,
        options: AggregateHandlerOptions = defaultAggHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID>

    suspend fun <R> createAsync(
        id: ID,
        options: AggregateHandlerOptions = defaultAggHandlerOptions,
        block: suspend MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID>

    fun <R> update(
        id: ID,
        options: AggregateHandlerOptions = defaultAggHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID>

    suspend fun <R> updateAsync(
        id: ID,
        options: AggregateHandlerOptions = defaultAggHandlerOptions,
        block: suspend MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID>
}

/**
 * Builds an [AggregateHandler] for [definition] backed by [store].
 * This overload rejects `audit()`.
 */
fun <AR : AggregateRoot, E : AggregateEvent, ID : Identifier> buildAggregateHandler(
    store: AggregateStore,
    definition: AggregateDefinition<AR, E>,
    retryExecutor: RetryExecutor = SimpleRetryExecutor,
    defaultOptions: AggregateHandlerOptions = defaultAggHandlerOptions,
): AggregateHandler<AR, E, ID> =
    DefaultAggregateHandler(
        store = store,
        definition = definition,
        retryExecutor = retryExecutor,
        defaultOptions = defaultOptions,
    )

/**
 * Builds an [AggregateHandler] that can persist [MutableAggregateScope.audit] facts.
 *
 * [AuditStore.write] stays stream-unaware. This overload writes the core [EncodedAudit].
 *
 * @param auditStore Stores encoded audit rows from [MutableAggregateScope.audit].
 */
fun <AR : AggregateRoot, E : AggregateEvent, ID : Identifier> buildAggregateHandler(
    store: AggregateStore,
    definition: AggregateDefinition<AR, E>,
    retryExecutor: RetryExecutor = SimpleRetryExecutor,
    defaultOptions: AggregateHandlerOptions = defaultAggHandlerOptions,
    auditStore: AuditStore<*, *>,
): AggregateHandler<AR, E, ID> =
    DefaultAggregateHandler(
        store = store,
        definition = definition,
        retryExecutor = retryExecutor,
        defaultOptions = defaultOptions,
        auditWrite = { audit, _, _ -> auditStore.write(audit) },
    )

/**
 * Builds an [AggregateHandler] that can persist [MutableAggregateScope.audit] facts
 * through an adapter writer.
 *
 * Use this when the store needs extra write columns that are not on [EncodedAudit]
 * and not on [AuditStore.write].
 *
 * @param auditWrite Persists the core encoded audit together with the current aggregate id
 * and optional creator.
 */
fun <AR : AggregateRoot, E : AggregateEvent, ID : Identifier> buildAggregateHandler(
    store: AggregateStore,
    definition: AggregateDefinition<AR, E>,
    retryExecutor: RetryExecutor = SimpleRetryExecutor,
    defaultOptions: AggregateHandlerOptions = defaultAggHandlerOptions,
    auditWrite: (EncodedAudit, AggregateId, String?) -> Unit,
): AggregateHandler<AR, E, ID> =
    DefaultAggregateHandler(
        store = store,
        definition = definition,
        retryExecutor = retryExecutor,
        defaultOptions = defaultOptions,
        auditWrite = auditWrite,
    )
