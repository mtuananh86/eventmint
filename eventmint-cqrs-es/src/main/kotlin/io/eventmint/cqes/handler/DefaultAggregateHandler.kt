package io.eventmint.cqes.handler

import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.retry.RetryExecutor
import io.eventmint.core.retry.RetrySpec
import io.eventmint.core.types.ids.Identifier
import io.eventmint.cqes.aggregate.BufferedAggregateScope
import io.eventmint.cqes.aggregate.DefaultBufferedAggregateScope
import io.eventmint.cqes.aggregate.MutableAggregateScope
import io.eventmint.cqes.aggregate.excludingPersistedWriteFailures
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.domain.types.ids.toAggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.defaultLoadStrategy
import io.eventmint.es.aggregate.repository.AggregateStore

internal class DefaultAggregateHandler<AR : AggregateRoot, E : AggregateEvent, ID : Identifier>(
    val store: AggregateStore,
    override val definition: AggregateDefinition<AR, E>,
    private val retryExecutor: RetryExecutor,
    private val defaultOptions: AggregateHandlerOptions,
    private val auditWrite: ((EncodedAudit, AggregateId, String?) -> Unit)? = null,
) : AggregateHandler<AR, E, ID> {
    private val loadStrategy
        get() = definition.defaultLoadStrategy()

    override fun load(id: ID): Aggregate<AR, E> =
        store.load(definition, id.toAggregateId(), loadStrategy)

    override fun find(id: ID): Aggregate<AR, E>? =
        try {
            load(id)
        } catch (_: AggregateNotFound) {
            null
        }

    override fun <R> create(
        id: ID,
        options: AggregateHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> =
        runCreateBlock(id, options, block)

    override suspend fun <R> createAsync(
        id: ID,
        options: AggregateHandlerOptions,
        block: suspend MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> =
        runCreateBlockAsync(id, options, block)

    override fun <R> update(
        id: ID,
        options: AggregateHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> =
        runUpdateBlock(id, options, block)

    override suspend fun <R> updateAsync(
        id: ID,
        options: AggregateHandlerOptions,
        block: suspend MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> =
        runUpdateBlockAsync(id, options, block)

    private fun bufferedCreateScope(
        id: ID,
        flushRetry: RetrySpec?,
    ): BufferedAggregateScope<AR, E, ID> =
        DefaultBufferedAggregateScope(
            retryExecutor = retryExecutor,
            store = store,
            definition = definition,
            aggregateId = id.toAggregateId(),
            domainId = id,
            createMode = true,
            flushRetry = flushRetry,
            auditWrite = auditWrite,
        )

    private fun bufferedUpdateScope(
        id: ID,
        flushRetry: RetrySpec?,
    ): BufferedAggregateScope<AR, E, ID> =
        DefaultBufferedAggregateScope(
            retryExecutor = retryExecutor,
            store = store,
            definition = definition,
            aggregateId = id.toAggregateId(),
            domainId = id,
            createMode = false,
            flushRetry = flushRetry,
            auditWrite = auditWrite,
        )

    private fun <R> runCreateBlock(
        id: ID,
        options: AggregateHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> {
        val flushRetry = resolveRetrySpec(options.flushRetry, defaultOptions.flushRetry)
        val retrySpec = resolveRetrySpec(options.retry, defaultOptions.retry)?.excludingPersistedWriteFailures()
        val op = {
            val scope = bufferedCreateScope(id, flushRetry)
            try {
                val r = scope.block()
                val commit = scope.flush()
                AggregateExecutionResult(r, commit)
            } catch (e: Throwable) {
                scope.dispose()
                throw e
            }
        }
        return if (retrySpec != null) retryExecutor.execute(retrySpec, op) else op()
    }

    private suspend fun <R> runCreateBlockAsync(
        id: ID,
        options: AggregateHandlerOptions,
        block: suspend BufferedAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> {
        val flushRetry = resolveRetrySpec(options.flushRetry, defaultOptions.flushRetry)
        val retrySpec = resolveRetrySpec(options.retry, defaultOptions.retry)?.excludingPersistedWriteFailures()
        val op: suspend () -> AggregateExecutionResult<R, ID> = {
            val scope = bufferedCreateScope(id, flushRetry)
            try {
                val r = scope.block()
                val commit = scope.flush()
                AggregateExecutionResult(r, commit)
            } catch (e: Throwable) {
                scope.dispose()
                throw e
            }
        }
        return if (retrySpec != null) retryExecutor.executeAsync(retrySpec) { op() } else op()
    }

    private fun <R> runUpdateBlock(
        id: ID,
        options: AggregateHandlerOptions,
        block: MutableAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> {
        val flushRetry = resolveRetrySpec(options.flushRetry, defaultOptions.flushRetry)
        val retrySpec = resolveRetrySpec(options.retry, defaultOptions.retry)?.excludingPersistedWriteFailures()
        val op = {
            val scope = bufferedUpdateScope(id, flushRetry)
            try {
                val r = scope.block()
                val commit = scope.flush()
                AggregateExecutionResult(r, commit)
            } catch (e: Throwable) {
                scope.dispose()
                throw e
            }
        }
        return if (retrySpec != null) retryExecutor.execute(retrySpec, op) else op()
    }

    private suspend fun <R> runUpdateBlockAsync(
        id: ID,
        options: AggregateHandlerOptions,
        block: suspend BufferedAggregateScope<AR, E, ID>.() -> R,
    ): AggregateExecutionResult<R, ID> {
        val flushRetry = resolveRetrySpec(options.flushRetry, defaultOptions.flushRetry)
        val retrySpec = resolveRetrySpec(options.retry, defaultOptions.retry)?.excludingPersistedWriteFailures()
        val op: suspend () -> AggregateExecutionResult<R, ID> = {
            val scope = bufferedUpdateScope(id, flushRetry)
            try {
                val r = scope.block()
                val commit = scope.flush()
                AggregateExecutionResult(r, commit)
            } catch (e: Throwable) {
                scope.dispose()
                throw e
            }
        }
        return if (retrySpec != null) retryExecutor.executeAsync(retrySpec) { op() } else op()
    }
}

private fun resolveRetrySpec(
    override: RetrySpec?,
    default: RetrySpec?,
): RetrySpec? = override ?: default
