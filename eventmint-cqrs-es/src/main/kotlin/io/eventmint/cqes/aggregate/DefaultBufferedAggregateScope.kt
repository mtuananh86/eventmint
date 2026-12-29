package io.eventmint.cqes.aggregate

import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.retry.RetryExecutor
import io.eventmint.core.retry.RetrySpec
import io.eventmint.core.types.ids.Identifier
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.defaultLoadStrategy
import io.eventmint.es.aggregate.repository.AggregateAppendResult
import io.eventmint.es.aggregate.repository.AggregateStore
import kotlinx.datetime.Instant
import java.util.concurrent.atomic.AtomicReference

internal data class PendingBatch<E : AggregateEvent>(
    val events: List<E>,
    val metadata: EventMetadata,
)

/**
 * Default [BufferedAggregateScope]: [emit] enqueues batches with per-batch metadata; [flush]
 * persists when the handler or command-bus session completes.
 *
 * **Terminology:**
 * - `root` — current working aggregate state; updated in memory on every [emit] (authoritative
 *   in-session state).
 * - `originalRoot` — root snapshot captured when the scope opened (before any [emit] calls);
 *   always `null` in create mode.
 * - `aggregate` — the persisted/materialized aggregate loaded from the store; may be `null` in
 *   create mode throughout the entire buffered session.
 * - `createDraftRoot` — internal in-memory accumulator used in create mode to fold buffered
 *   events into [root] before any store I/O occurs.
 *
 * **Create mode** (`createMode = true`):
 * - No store load at construction. The aggregate is assumed to be new.
 * - Before the first [emit]: [root] is unavailable; [aggregate] is `null`; [originalRoot] is `null`.
 * - After the first [emit]: [root] is available — it reflects the in-memory draft state maintained
 *   by the internal `createDraftRoot` accumulator. [aggregate] remains `null` for the entire
 *   buffered session; no materialized aggregate exists in memory until after flush.
 * - [emit] only stages events in memory — no store I/O occurs during the session.
 * - On [flush], consecutive batches with identical metadata are combined. The first combined batch
 *   uses [AggregateStore.create]; if the aggregate already exists the store throws
 *   [io.eventmint.domain.aggregate.AggregateAlreadyExists] — no silent fallback to update.
 * - Subsequent combined batches with different metadata use [AggregateStore.append] with version
 *   seeded from the create result.
 *
 * **Update mode** (`createMode = false`):
 * - The scope may operate in create or update mode depending on configuration; in update mode the
 *   aggregate is loaded from the store at construction. If the aggregate does not exist,
 *   [io.eventmint.domain.aggregate.AggregateNotFound] is thrown immediately — no silent upsert fallback.
 * - [root], [originalRoot], and [aggregate] are available immediately after construction.
 * - After each [emit], [root] updates immediately to reflect all buffered (staged) events.
 *   [aggregate.version] and [aggregate.eventRecords] retain their persisted (pre-flush) values
 *   until the session is flushed — [root] is the authoritative in-session state; [aggregate]
 *   represents the persisted snapshot at the start of the session.
 * - On [flush], consecutive batches with identical metadata are combined, then each combined batch
 *   uses [AggregateStore.append] with optimistic version chaining. Batches whose metadata differs
 *   stay separate.
 * - An empty flush (no [emit] calls) is a no-op and returns `committed = false`.
 *
 * The scope is confined to one execution flow and is not thread-safe. After [flush] or [dispose],
 * [emit] and a second [flush] fail. [dispose] after [flush] is allowed.
 */
internal class DefaultBufferedAggregateScope<
    AR : AggregateRoot,
    E : AggregateEvent,
    ID : Identifier,
>(
    private val retryExecutor: RetryExecutor,
    private val store: AggregateStore,
    override val definition: AggregateDefinition<AR, E>,
    private val aggregateId: AggregateId,
    private val domainId: ID,
    override val createMode: Boolean,
    private val flushRetry: RetrySpec? = null,
    private val auditWrite: ((EncodedAudit, AggregateId, String?) -> Unit)? = null,
) : BufferedAggregateScope<AR, E, ID> {
    override val id: ID get() = domainId

    // Update mode: loaded from the store at construction; root is updated in-memory as events
    // are buffered via emit(). version and eventRecords reflect the persisted (pre-flush) state.
    // Create mode: always null — no materialized aggregate exists in memory during a buffered
    // create session. Draft root state is tracked separately via createDraftRoot.
    // Cleared to null after flush in both modes.
    private var loadedAggregate: Aggregate<AR, E>?

    private val pendingBatches = mutableListOf<PendingBatch<E>>()
    private val pendingAudits = mutableListOf<PendingAudit>()

    // Accumulates folded event state for create mode between emit() calls and flush().
    // Only used in create mode; null in update mode and cleared to null after flushCreate().
    private var createDraftRoot: AR? = null
    private var originalRootSnapshot: AR?

    /**
     * Tracks the expected version for the next [store.append] call.
     *
     * - Update mode: initialised at construction from the loaded aggregate's version.
     * - Create mode: `null` until [flushCreate] sets it from [AggregateStore.create]'s result.
     *   Note: [loadedAggregate] is NOT set by [flushCreate]; it remains `null` in create mode.
     * - Advanced to [AggregateAppendResult.newVersion] after each successful append.
     */
    private var nextExpectedVersion: Long?

    private val lifecycle = AtomicReference(Lifecycle.ACTIVE)

    init {
        if (createMode) {
            // Create mode: skip store load entirely — explicit create intent.
            // Duplicate detection happens at flush via the store's AggregateAlreadyExists error,
            // not eagerly at construction.
            loadedAggregate = null
            originalRootSnapshot = null
            nextExpectedVersion = null
        } else {
            // Update mode: load the aggregate now; AggregateNotFound propagates if missing.
            // No silent upsert fallback — missing aggregate is a hard failure.
            loadedAggregate = store.load(
                definition,
                aggregateId,
                definition.defaultLoadStrategy()
            )
            originalRootSnapshot = loadedAggregate!!.root
            nextExpectedVersion = loadedAggregate!!.version
        }
    }

    override val aggregate: Aggregate<AR, E>?
        get() = loadedAggregate

    override val version: Long
        get() = loadedAggregate?.version ?: nextExpectedVersion ?: 0L

    override val originalRoot: AR?
        get() = originalRootSnapshot

    override val root: AR
        get() =
            loadedAggregate?.root
                ?: createDraftRoot
                ?: error(
                    "root is not available before the first emit() during aggregate creation"
                )

    override val hasChanges: Boolean
        get() = pendingBatches.isNotEmpty() || pendingAudits.isNotEmpty()

    override fun emit(events: List<E>, metadata: EventMetadata) {
        requireActive("emit()")
        require(events.isNotEmpty()) { "emit() requires at least one event" }
        val meta = metadata
        val batch = events.toList()
        pendingBatches += PendingBatch(batch, meta)
        if (loadedAggregate == null) {
            for (e in batch) {
                createDraftRoot =
                    if (createDraftRoot == null) {
                        definition.create(e)
                    } else {
                        definition.update(createDraftRoot!!, e)
                    }
            }
        } else {
            val agg = loadedAggregate!!
            loadedAggregate = agg.copy(
                root = batch.fold(agg.root) { acc, e -> definition.update(acc, e) }
            )
        }
    }

    override fun audit(
        type: String,
        payload: String,
        metadata: String,
        occurredAt: Instant,
        createdBy: String?,
    ) {
        requireActive("audit()")
        check(auditWrite != null) { "audit() requires an audit writer on the aggregate handler" }
        pendingAudits +=
            PendingAudit(
                audit =
                    encodedAudit(
                        definition = definition,
                        type = type,
                        payload = payload,
                        metadata = metadata,
                        occurredAt = occurredAt,
                    ),
                createdBy = createdBy,
            )
    }

    /**
     * Persists all staged batches. Routes to the create or update path based on [createMode]:
     * - `createMode = true` → [flushCreate]: first batch via [AggregateStore.create], rest via append.
     * - `createMode = false` → [flushUpdate]: all batches via [AggregateStore.append].
     */
    override fun flush(): AggregateCommitResult<ID> {
        check(lifecycle.compareAndSet(Lifecycle.ACTIVE, Lifecycle.FLUSHING)) {
            "flush() is not allowed after ${lifecycle.get().name.lowercase()}"
        }
        return try {
            val result =
                if (createMode) {
                    flushCreate()
                } else {
                    flushUpdate()
                }
            persistAudits()
            lifecycle.set(Lifecycle.COMMITTED)
            result
        } catch (error: Throwable) {
            lifecycle.set(Lifecycle.DISPOSED)
            throw error
        }
    }

    /**
     * Create path: the first batch uses [AggregateStore.create]; subsequent batches use
     * [appendBatchOnce] with [nextExpectedVersion] seeded from the create result.
     * If the aggregate already exists, [AggregateStore.create] throws
     * [io.eventmint.domain.aggregate.AggregateAlreadyExists] — no fallback.
     */
    private fun flushCreate(): AggregateCommitResult<ID> {
        require(pendingBatches.isNotEmpty()) { "create block must emit at least one event" }
        val batches = coalesceSameMetadata(pendingBatches)
        pendingBatches.clear()
        val first = batches.first()
        val results = mutableListOf<AggregateAppendResult>()
        val createResult =
            persistFlushCall {
                store.create(
                    def = definition,
                    id = aggregateId,
                    newEvents = first.events,
                    metadata = first.metadata,
                )
            }
        results += createResult
        nextExpectedVersion = createResult.newVersion
        for (batch in batches.drop(1)) {
            results += appendBatchOnce(batch.events, batch.metadata)
        }
        createDraftRoot = null
        return AggregateCommitResult(
            aggregateId = domainId,
            results = results,
            finalVersion = results.last().newVersion,
            committed = true,
        )
    }

    /**
     * Update path: [nextExpectedVersion] (set at construction from the loaded aggregate's version)
     * drives the first append; each subsequent batch uses the version returned by the previous one.
     * Empty staged work yields a no-op [AggregateCommitResult] without touching the store.
     */
    private fun flushUpdate(): AggregateCommitResult<ID> {
        if (pendingBatches.isEmpty()) {
            return AggregateCommitResult(
                aggregateId = domainId,
                results = emptyList(),
                finalVersion = loadedAggregate!!.version,
                committed = pendingAudits.isNotEmpty(),
            )
        }
        val batches = coalesceSameMetadata(pendingBatches)
        pendingBatches.clear()
        val results = mutableListOf<AggregateAppendResult>()
        try {
            for (batch in batches) {
                results += appendBatchOnce(batch.events, batch.metadata)
            }
        } finally {
            loadedAggregate = null
        }
        return AggregateCommitResult(
            aggregateId = domainId,
            results = results,
            finalVersion = results.last().newVersion,
            committed = true,
        )
    }

    override fun dispose() {
        check(lifecycle.get() != Lifecycle.FLUSHING) {
            "dispose() is not allowed while flush is in progress"
        }
        lifecycle.set(Lifecycle.DISPOSED)
        pendingBatches.clear()
        pendingAudits.clear()
        loadedAggregate = null
        originalRootSnapshot = null
        createDraftRoot = null
        nextExpectedVersion = null
    }

    /**
     * Combines consecutive staged batches that share the same metadata map.
     * Different metadata keeps a batch boundary so append metadata stays attached to the events that asked for it.
     */
    private fun coalesceSameMetadata(batches: List<PendingBatch<E>>): List<PendingBatch<E>> {
        if (batches.isEmpty()) return emptyList()
        val combined = mutableListOf<PendingBatch<E>>()
        for (batch in batches) {
            val previous = combined.lastOrNull()
            if (previous != null && previous.metadata == batch.metadata) {
                combined[combined.lastIndex] = previous.copy(events = previous.events + batch.events)
            } else {
                combined += batch
            }
        }
        return combined
    }

    private fun persistAudits() {
        val write = auditWrite ?: return
        val audits = pendingAudits.toList()
        pendingAudits.clear()
        for (pending in audits) {
            persistFlushCall {
                write(pending.audit, aggregateId, pending.createdBy)
            }
        }
    }

    private fun requireActive(operation: String) {
        check(lifecycle.get() == Lifecycle.ACTIVE) {
            "$operation is not allowed after ${lifecycle.get().name.lowercase()}"
        }
    }

    private enum class Lifecycle {
        ACTIVE,
        FLUSHING,
        COMMITTED,
        DISPOSED,
    }

    /**
     * Appends [newEvents] using the [nextExpectedVersion] observed **before** [persistFlushCall].
     *
     * The expected version is fixed for the whole flush-retry attempt: there is **no** store
     * reload here. If another writer advances persistence, [store.append] fails with
     * [io.eventmint.domain.aggregate.AggregateOutOfDate]; [flushRetry] may retry the same append with
     * the same expected version, which only helps when the store rejected the write **without**
     * advancing the persisted version (e.g. an infrastructure-layer fault). If the persisted
     * version moved, retries keep failing until [flushRetry] exhausts — use an outer block
     * retry (handler or bus `retry` / `blockRetry`) so the scope is reconstructed from the store.
     *
     * On success, [nextExpectedVersion] advances to [AggregateAppendResult.newVersion] for the
     * next batch in this flush.
     */
    private fun appendBatchOnce(
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        val expectedVersion =
            nextExpectedVersion ?: error("nextExpectedVersion is not initialized")

        val result =
            persistFlushCall {
                store.append(
                    def = definition,
                    id = aggregateId,
                    expectedVersion = expectedVersion,
                    newEvents = newEvents,
                    metadata = metadata,
                )
            }

        nextExpectedVersion = result.newVersion
        return result
    }

    /**
     * Wraps a single persistence call with [flushRetry] if configured.
     * Uses [RetryExecutor.execute] so flush remains usable from synchronous handler APIs.
     */
    private fun <T> persistFlushCall(body: () -> T): T =
        flushRetry
            ?.excludingPersistedWriteFailures()
            ?.let { retryExecutor.execute(it, body) }
            ?: body()
}
