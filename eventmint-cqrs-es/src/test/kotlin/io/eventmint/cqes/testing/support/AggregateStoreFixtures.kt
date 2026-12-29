package io.eventmint.cqes.testing.support

import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.dispatch.NoopEventDispatcher
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy
import io.eventmint.es.aggregate.repository.AggregateAppendResult
import io.eventmint.es.aggregate.repository.AggregateAppender
import io.eventmint.es.aggregate.repository.AggregateCreator
import io.eventmint.es.aggregate.repository.AggregateLoader
import io.eventmint.es.aggregate.repository.AggregateStore
import io.eventmint.es.aggregate.repository.buildAggregateStore
import io.eventmint.es.event.repository.EventStore
import io.eventmint.es.exception.RetryablePersistenceException

/**
 * Builds an [AggregateStore] backed by an in-memory [EventStore] (shared test infrastructure).
 */
internal fun inMemoryAggregateStore(
    eventStore: EventStore = InMemoryEventStore(),
    eventDispatcher: EventDispatcher = NoopEventDispatcher,
): AggregateStore = buildAggregateStore(eventStore, eventDispatcher)

/**
 * Throws [AggregateOutOfDate] on the first [failuresLeft] create calls, then delegates.
 * Useful for whole-block retry tests that classify optimistic concurrency conflicts.
 */
internal class FailFirstCreatesAggregateStore(
    private val delegate: AggregateStore,
    private var failuresLeft: Int,
) : AggregateStore {
    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (failuresLeft > 0) {
            failuresLeft--
            throw AggregateOutOfDate(id)
        }
        return delegate.create(def, id, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.append(def, id, expectedVersion, newEvents, metadata)
}

/**
 * Throws [AggregateOutOfDate] on the first [failuresLeft] append calls, then delegates.
 * Used for optimistic concurrency tests where the retry policy intentionally retries
 * [AggregateOutOfDate] at the whole-block level.
 */
internal class FailFirstAppendsAggregateStore(
    private val delegate: AggregateStore,
    private var failuresLeft: Int,
) : AggregateStore {
    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (failuresLeft > 0) {
            failuresLeft--
            throw AggregateOutOfDate(id)
        }
        return delegate.append(def, id, expectedVersion, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.create(def, id, newEvents, metadata)
}

/**
 * Throws [RetryablePersistenceException] on the first [failuresLeft] create calls, then delegates.
 * Useful for flush-level retry tests on the create path.
 */
internal class FailFirstRetryableCreatesAggregateStore(
    private val delegate: AggregateStore,
    private var failuresLeft: Int,
) : AggregateStore {
    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (failuresLeft > 0) {
            failuresLeft--
            throw RetryablePersistenceException("simulated transient create failure for $id")
        }
        return delegate.create(def, id, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.append(def, id, expectedVersion, newEvents, metadata)
}

/**
 * Throws [RetryablePersistenceException] on the first [failuresLeft] append calls, then delegates.
 * Useful for flush-level retry tests on the append path.
 */
internal class FailFirstRetryableAppendsAggregateStore(
    private val delegate: AggregateStore,
    private var failuresLeft: Int,
) : AggregateStore {
    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (failuresLeft > 0) {
            failuresLeft--
            throw RetryablePersistenceException("simulated transient append failure for $id")
        }
        return delegate.append(def, id, expectedVersion, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.create(def, id, newEvents, metadata)
}

/** Counts [AggregateLoader.load] calls — for §6 lazy-load tests. */
internal class CountingLoadAggregateStore(
    private val delegate: AggregateStore,
) : AggregateStore {
    var loadInvocations: Int = 0
        private set

    fun resetLoadCount() {
        loadInvocations = 0
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> {
        loadInvocations++
        return delegate.load(def, id, loadStrategy)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.append(def, id, expectedVersion, newEvents, metadata)

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.create(def, id, newEvents, metadata)
}

/** Captures persistence metadata for [AggregateCreator.create] / [AggregateAppender.append]. */
internal class RecordingMetadataStore(
    private val delegate: AggregateStore,
) : AggregateStore {
    var lastCreateMetadata: EventMetadata? = null
    val appendMetadataBatches: MutableList<EventMetadata> = mutableListOf()

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        appendMetadataBatches += metadata
        return delegate.append(def, id, expectedVersion, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        lastCreateMetadata = metadata
        return delegate.create(def, id, newEvents, metadata)
    }
}

/** Counts [AggregateCreator.create] and [AggregateAppender.append] invocations. */
internal class CountingWritesAggregateStore(
    private val delegate: AggregateStore,
) : AggregateStore {
    var createInvocations: Int = 0
        private set
    var appendInvocations: Int = 0
        private set

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        createInvocations++
        return delegate.create(def, id, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        appendInvocations++
        return delegate.append(def, id, expectedVersion, newEvents, metadata)
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)
}

/**
 * First [appendCountBeforeFailure] appends delegate normally; the next append throws [failure]
 * without persisting (simulates non-retryable failure after a successful batch).
 */
internal class FailAppendAfterAggregateStore(
    private val delegate: AggregateStore,
    private val appendCountBeforeFailure: Int,
    private val failure: () -> Throwable = { IllegalStateException("simulated append failure after partial flush") },
) : AggregateStore {
    private var completedAppends: Int = 0

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (completedAppends >= appendCountBeforeFailure) {
            throw failure()
        }
        val result = delegate.append(def, id, expectedVersion, newEvents, metadata)
        completedAppends++
        return result
    }

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> = delegate.load(def, id, loadStrategy)

    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult = delegate.create(def, id, newEvents, metadata)
}
