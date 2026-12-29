/**
 * White-box tests for [DefaultBufferedAggregateScope]:
 *
 * §1 Create mode — no store load at construction; correct initial state.
 * §2 Update mode — loads from store at construction; throws [AggregateNotFound] when missing.
 * §3 Create path — root draft, single-batch, multi-batch version chaining, empty guard,
 *    duplicate-aggregate failure at flush.
 * §4 Update path — properties at construction, originalRoot immutability, empty no-op,
 *    version chaining.
 * §5 Optimistic concurrency — [AggregateOutOfDate] propagated for stale-write scenarios.
 * §6 flushRetry — retries transient store failures; does NOT reload; true conflicts still propagate.
 * §7 Block-level retry (handler) — each attempt creates a fresh scope and reloads from the store.
 * §8 Abandon — clears all mutable state.
 * §9 Lifecycle — reject emit/flush after flush or dispose; concurrent flush allows one winner.
 */
package io.eventmint.cqes.testing.framework.aggregate

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.retry.RetrySpec
import io.eventmint.cqes.aggregate.DefaultBufferedAggregateScope
import io.eventmint.cqes.aggregate.appendMetadata
import io.eventmint.cqes.handler.AggregateHandlerOptions
import io.eventmint.cqes.testing.domain.business.*
import io.eventmint.cqes.testing.support.*
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.domain.types.ids.toAggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy
import io.eventmint.es.aggregate.repository.AggregateAppendResult
import io.eventmint.es.aggregate.repository.AggregateStore
import io.eventmint.es.aggregate.retry.AggregateRetries
import io.eventmint.es.exception.RetryablePersistenceException
import org.junit.jupiter.api.Nested
import kotlin.test.*
import kotlin.time.Duration.Companion.ZERO

// ─── Local test-only store wrappers ───────────────────────────────────────────

/**
 * Intercepts each [append] call. After the Nth successful append ([injectAfterN], 1-indexed) the
 * [onAfterNthAppend] callback fires (e.g. to inject a concurrent write into the underlying store).
 * The result is still returned normally; any [AggregateOutOfDate] from subsequent appends in the
 * same flush will surface to the caller.
 */
private class ConcurrentWriteAfterNthAppendStore(
    private val delegate: AggregateStore,
    private val injectAfterN: Int,
    private val onAfterNthAppend: () -> Unit,
) : AggregateStore by delegate {
    private var successfulAppends = 0

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        val result = delegate.append(def, id, expectedVersion, newEvents, metadata)
        successfulAppends++
        if (successfulAppends == injectAfterN) {
            onAfterNthAppend()
        }
        return result
    }
}

/**
 * On the very first [append], fires [injectBeforeAppend] (so a concurrent writer can bump the
 * version), then delegates — which will fail with [AggregateOutOfDate] because the injected
 * write already took the expected slot.
 * Subsequent appends delegate normally (for block-retry success).
 */
private class InjectThenFailOnFirstAppendStore(
    private val delegate: AggregateStore,
    private val injectBeforeAppend: () -> Unit,
) : AggregateStore by delegate {
    private var done = false

    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        if (!done) {
            done = true
            injectBeforeAppend()
        }
        return delegate.append(def, id, expectedVersion, newEvents, metadata)
    }
}

// ─── Test class ───────────────────────────────────────────────────────────────

class BufferedAggregateScopeTest {
    private val ctx = CommandContext()

    /** Construct a [DefaultBufferedAggregateScope] directly for white-box testing. */
    private fun scope(
        store: AggregateStore,
        id: BusinessId,
        createMode: Boolean = false,
        flushRetry: RetrySpec? = null,
    ) = DefaultBufferedAggregateScope<Business, BusinessEvent, BusinessId>(
        retryExecutor = io.eventmint.core.retry.SimpleRetryExecutor,
        store = store,
        definition = BusinessDefinition,
        aggregateId = id.toAggregateId(),
        domainId = id,
        createMode = createMode,
        flushRetry = flushRetry,
    )

    /** Seed one aggregate (name="Initial") and return its id. */
    private fun seedAggregate(
        store: AggregateStore,
        id: BusinessId = BusinessId.randomId(),
        name: String = "Initial",
    ): BusinessId {
        businessHandler(store).create(id) { createBusiness(ctx, name) }
        return id
    }

    // ── §1 Create mode ────────────────────────────────────────────────────────

    @Nested
    inner class CreateMode {
        @Test
        fun `create mode does not call store load at construction`() {
            val base = inMemoryAggregateStore()
            val counting = CountingLoadAggregateStore(base)
            counting.resetLoadCount()
            val id = BusinessId.randomId()

            scope(counting, id, createMode = true)

            assertEquals(0, counting.loadInvocations)
        }

        @Test
        fun `create mode - createMode true - all properties null or empty before emit`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()

            val scope = scope(store, id, createMode = true)

            assertTrue(scope.createMode)
            assertNull(scope.aggregate)
            assertNull(scope.originalRoot)
            assertFalse(scope.hasChanges)
        }

        @Test
        fun `create mode on existing aggregate - no error at construction - fails at flush`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store)

            // Construction does not load → no error here even though aggregate exists.
            val scope = scope(store, id, createMode = true)
            scope.emit(BusinessCreated(businessId = id, name = "Dup"), ctx.appendMetadata())

            // The store rejects the duplicate at flush time.
            assertFailsWith<AggregateAlreadyExists> { scope.flush() }
        }

        @Test
        fun `create mode duplicate error leaves no extra store writes before flush`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = seedAggregate(counting) // createInvocations = 1

            val scope = scope(counting, id, createMode = true)
            scope.emit(BusinessCreated(businessId = id, name = "Dup"), ctx.appendMetadata())

            assertFailsWith<AggregateAlreadyExists> { scope.flush() }

            assertEquals(2, counting.createInvocations) // seed + the failing create attempt
            assertEquals(0, counting.appendInvocations)
        }
    }

    // ── §2 Update mode ────────────────────────────────────────────────────────

    @Nested
    inner class UpdateMode {
        @Test
        fun `update mode loads aggregate at construction - exactly once`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base)
            val counting = CountingLoadAggregateStore(base)

            scope(counting, id, createMode = false)

            assertEquals(1, counting.loadInvocations)
        }

        @Test
        fun `update mode - existing aggregate - createMode false - root and originalRoot loaded`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store, name = "Acme")

            val scope = scope(store, id, createMode = false)

            assertFalse(scope.createMode)
            assertNotNull(scope.aggregate)
            assertEquals(1L, scope.aggregate!!.version)
            assertEquals("Acme", scope.root.name)
            assertEquals("Acme", scope.originalRoot!!.name)
            assertFalse(scope.hasChanges)
        }

        @Test
        fun `update mode on missing aggregate - throws AggregateNotFound at construction`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()

            assertFailsWith<AggregateNotFound> {
                scope(store, id, createMode = false)
            }
        }

        @Test
        fun `update mode missing aggregate error happens before any emit or flush`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = BusinessId.randomId()

            assertFailsWith<AggregateNotFound> {
                scope(counting, id, createMode = false)
            }

            assertEquals(0, counting.createInvocations)
            assertEquals(0, counting.appendInvocations)
        }
    }

    // ── §3 Create path ────────────────────────────────────────────────────────

    @Nested
    inner class CreatePath {
        @Test
        fun `root not available before first emit`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            assertFailsWith<IllegalStateException> { scope.root }
        }

        @Test
        fun `aggregate remains null throughout create path - not materialized until flush`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            assertNull(scope.aggregate)
            scope.emit(BusinessCreated(businessId = id, name = "X"), ctx.appendMetadata())
            assertNull(scope.aggregate) // no store row yet
        }

        @Test
        fun `originalRoot is null throughout create path`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            assertNull(scope.originalRoot)
            scope.emit(BusinessCreated(businessId = id, name = "Y"), ctx.appendMetadata())
            assertNull(scope.originalRoot) // still null after emit
        }

        @Test
        fun `root and hasChanges available after first emit - reflects draft state`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "Draft"), ctx.appendMetadata())

            assertEquals("Draft", scope.root.name)
            assertTrue(scope.hasChanges)
        }

        @Test
        fun `draft root folds subsequent emits in memory`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "V1"), ctx.appendMetadata())
            scope.emit(BusinessRenamed("V2"), ctx.appendMetadata())
            scope.emit(BusinessBioUpdated("bio"), ctx.appendMetadata())

            assertEquals("V2", scope.root.name)
            assertEquals("bio", scope.root.bio)
        }

        @Test
        fun `single-batch flush - uses store create - committed true - version 1`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = BusinessId.randomId()
            val scope = scope(counting, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "Created"), ctx.appendMetadata())
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals(1L, result.finalVersion)
            assertEquals(1, result.results.size)
            assertEquals(1, counting.createInvocations)
            assertEquals(0, counting.appendInvocations)
        }

        @Test
        fun `multi-batch flush - same metadata combines into one create`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = BusinessId.randomId()
            val scope = scope(counting, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "B1"), ctx.appendMetadata())
            scope.emit(BusinessRenamed("B2"), ctx.appendMetadata())
            scope.emit(BusinessBioUpdated("B3"), ctx.appendMetadata())
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals(3L, result.finalVersion)
            assertEquals(1, result.results.size)
            assertEquals(3L, result.results[0].newVersion)
            assertEquals(1, counting.createInvocations)
            assertEquals(0, counting.appendInvocations)
        }

        @Test
        fun `multi-batch flush - different metadata keeps create then append`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = BusinessId.randomId()
            val scope = scope(counting, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "B1"), MapEventMetadata(mapOf("batch" to "a")))
            scope.emit(BusinessRenamed("B2"), MapEventMetadata(mapOf("batch" to "b")))
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals(2L, result.finalVersion)
            assertEquals(2, result.results.size)
            assertEquals(1, counting.createInvocations)
            assertEquals(1, counting.appendInvocations)
        }

        @Test
        fun `empty create flush - throws require at least one event`() {
            val scope = scope(inMemoryAggregateStore(), BusinessId.randomId(), createMode = true)

            assertFailsWith<IllegalArgumentException> { scope.flush() }
        }
    }

    // ── §4 Update path ────────────────────────────────────────────────────────

    @Nested
    inner class UpdatePath {
        @Test
        fun `properties available immediately at construction - no emit needed`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store, name = "Seeded") // v1

            val scope = scope(store, id, createMode = false)

            assertEquals("Seeded", scope.root.name)
            assertEquals("Seeded", scope.originalRoot!!.name)
            assertEquals(1L, scope.aggregate!!.version)
            assertFalse(scope.hasChanges)
        }

        @Test
        fun `originalRoot is immutable after emit - root reflects in-memory fold`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store, name = "Old")

            val scope = scope(store, id, createMode = false)
            scope.emit(BusinessRenamed("New"), ctx.appendMetadata())
            scope.emit(BusinessBioUpdated("bio"), ctx.appendMetadata())

            assertEquals("Old", scope.originalRoot!!.name) // unchanged
            assertEquals("New", scope.root.name)
            assertEquals("bio", scope.root.bio)
        }

        @Test
        fun `empty flush - committed false - finalVersion from loaded aggregate - no store writes`() {
            val counting = CountingWritesAggregateStore(inMemoryAggregateStore())
            val id = seedAggregate(counting) // v1, createInvocations = 1

            val scope = scope(counting, id, createMode = false)
            val result = scope.flush()

            assertFalse(result.committed)
            assertEquals(1L, result.finalVersion)
            assertTrue(result.results.isEmpty())
            assertEquals(0, counting.appendInvocations) // no extra writes
        }

        @Test
        fun `single-batch flush - append with loaded version as expectedVersion - committed true`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base, name = "V1") // v1 — seed via base, not through counting
            val counting = CountingWritesAggregateStore(base)

            val scope = scope(counting, id, createMode = false)
            scope.emit(BusinessRenamed("V2"), ctx.appendMetadata())
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals(2L, result.finalVersion)
            assertEquals(1, result.results.size)
            assertEquals(2L, result.results[0].newVersion)
            assertEquals(1, counting.appendInvocations)
            assertEquals(0, counting.createInvocations) // no create on update path
        }

        @Test
        fun `multi-batch flush - same metadata combines into one append`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base, name = "Base") // v1 — seed via base, not through counting
            val counting = CountingWritesAggregateStore(base)

            val scope = scope(counting, id, createMode = false)
            scope.emit(BusinessRenamed("R1"), ctx.appendMetadata())
            scope.emit(BusinessBioUpdated("B1"), ctx.appendMetadata())
            val result = scope.flush()

            assertEquals(3L, result.finalVersion)
            assertEquals(1, result.results.size)
            assertEquals(3L, result.results[0].newVersion)
            assertEquals(1, counting.appendInvocations)
            assertEquals(0, counting.createInvocations)
        }

        @Test
        fun `multi-batch flush - different metadata keeps separate appends`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base, name = "Base")
            val counting = CountingWritesAggregateStore(base)

            val scope = scope(counting, id, createMode = false)
            scope.emit(BusinessRenamed("R1"), MapEventMetadata(mapOf("batch" to "a")))
            scope.emit(BusinessBioUpdated("B1"), MapEventMetadata(mapOf("batch" to "b")))
            val result = scope.flush()

            assertEquals(3L, result.finalVersion)
            assertEquals(2, result.results.size)
            assertEquals(2L, result.results[0].newVersion)
            assertEquals(3L, result.results[1].newVersion)
            assertEquals(2, counting.appendInvocations)
        }
    }

    // ── §5 Optimistic concurrency ─────────────────────────────────────────────

    @Nested
    inner class OptimisticConcurrency {
        @Test
        fun `concurrent write between construction and flush - throws AggregateOutOfDate`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store) // v1

            val scope = scope(store, id, createMode = false) // loads v1
            scope.emit(BusinessRenamed("Mine"), ctx.appendMetadata())

            // Concurrent write bumps aggregate to v2
            businessHandler(store).update(id) { rename(ctx, "Concurrent") }

            // Our flush uses expectedVersion=1, store is at v2 → conflict
            assertFailsWith<AggregateOutOfDate> { scope.flush() }
        }

        @Test
        fun `batch update throws AggregateOutOfDate`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base) // v1

            // After our first batch (v1→v2), inject a concurrent write (v2→v3) into base.
            // Our second batch then uses expectedVersion=2 but store is at v3 → AggregateOutOfDate.
            val interloper = ConcurrentWriteAfterNthAppendStore(base, injectAfterN = 1) {
                base.append(
                    def = BusinessDefinition,
                    id = id.toAggregateId(),
                    expectedVersion = 2L, // v2 is what our first batch produced
                    newEvents = listOf(BusinessRenamed("Interloper")),
                    metadata = EmptyEventMetadata,
                )
            }

            val scope = scope(interloper, id, createMode = false) // loads v1

            // batch1: v1→v2, then inject v2→v3. Different metadata keeps the batch boundary.
            scope.emit(BusinessRenamed("Batch1"), MapEventMetadata(mapOf("batch" to "1")))

            // batch2: expectedV=2, store=3 → CONFLICT
            scope.emit(BusinessBioUpdated("Batch2"), MapEventMetadata(mapOf("batch" to "2")))

            assertFailsWith<AggregateOutOfDate> { scope.flush() }
        }

        @Test
        fun `batch create subsequent append throws AggregateOutOfDate`() {
            val base = inMemoryAggregateStore()
            val id = BusinessId.randomId()

            // First append in the create flush (batch2 after store.create()) will fail.
            // FailFirstAppendsAggregateStore throws AggregateOutOfDate without writing,
            // simulating a concurrent writer that took the v1 slot right after our store.create().
            val flaky = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 1)

            val scope = scope(flaky, id, createMode = true)
            scope.emit(BusinessCreated(businessId = id, name = "Batch1"), MapEventMetadata(mapOf("batch" to "1")))
            scope.emit(BusinessRenamed("Batch2"), MapEventMetadata(mapOf("batch" to "2")))

            // store.create() succeeds (batch1, v1); store.append(expectedV=1, batch2) → AggregateOutOfDate
            assertFailsWith<AggregateOutOfDate> { scope.flush() }
        }
    }

    // ── §6 flushRetry ────────────────────────────────────────────────────────

    @Nested
    inner class FlushRetry {
        private val persistenceRetry = AggregateRetries.transientPersistence(maxAttempts = 5, delay = { ZERO })

        @Test
        fun `transient append failure - flushRetry retries and succeeds`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base) // v1
            val flaky = FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 2)

            val scope = scope(flaky, id, createMode = false, flushRetry = persistenceRetry)
            scope.emit(BusinessRenamed("Retried"), ctx.appendMetadata())
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals("Retried", base.load(BusinessDefinition, id.toAggregateId()).root.name)
        }

        @Test
        fun `transient create failure - flushRetry retries and succeeds`() {
            val base = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val flaky = FailFirstRetryableCreatesAggregateStore(delegate = base, failuresLeft = 2)

            val scope = scope(flaky, id, createMode = true, flushRetry = persistenceRetry)
            scope.emit(BusinessCreated(businessId = id, name = "RetryCreate"), ctx.appendMetadata())
            val result = scope.flush()

            assertTrue(result.committed)
            assertEquals("RetryCreate", base.load(BusinessDefinition, id.toAggregateId()).root.name)
        }

        @Test
        fun `real concurrent write - flushRetry does not reload - AggregateOutOfDate propagates`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store) // v1

            val scope = scope(store, id, createMode = false, flushRetry = persistenceRetry)
            scope.emit(BusinessRenamed("Mine"), ctx.appendMetadata())

            // Concurrent write bumps store to v2 while our scope still expects v1.
            businessHandler(store).update(id) { rename(ctx, "Concurrent") }

            // appendBatchOnce fixes expectedVersion=1 for the whole persistFlushCall; no reload
            // rebases onto v2, so flushRetry cannot recover.
            assertFailsWith<AggregateOutOfDate> { scope.flush() }
        }

        @Test
        fun `flushRetry exhausted when store keeps failing - AggregateOutOfDate propagates`() {
            // If the store fails more times than maxAttempts (e.g. a hot-spot aggregate),
            // retries exhaust and AggregateOutOfDate propagates to the caller.
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base) // v1
            val alwaysFlaky = FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 10)

            val scope = scope(alwaysFlaky, id, createMode = false, flushRetry = persistenceRetry)
            scope.emit(BusinessRenamed("Mine"), ctx.appendMetadata())

            assertFailsWith<io.eventmint.es.exception.RetryablePersistenceException> { scope.flush() }
        }

        @Test
        fun `flushRetry retries append without extra load calls`() {
            // appendBatchOnce does not load on retry; only the construction load counts.
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base) // v1
            val counting = CountingLoadAggregateStore(
                FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 2),
            )
            counting.resetLoadCount() // reset after seedAggregate

            val scope = scope(counting, id, createMode = false, flushRetry = persistenceRetry)
            counting.resetLoadCount() // reset after scope construction load

            scope.emit(BusinessRenamed("R"), ctx.appendMetadata())
            scope.flush() // 2 synthetic OutOfDate, then success — no loads inside appendBatchOnce

            assertEquals(0, counting.loadInvocations)
        }
    }

    // ── §7 Block-level retry (handler) ───────────────────────────────────────

    @Nested
    inner class BlockLevelRetry {
        @Test
        fun `each retry attempt creates a fresh scope and reloads aggregate from store`() {
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base, name = "Original") // v1
            // Fail 2 append calls; block-level retry will re-create the scope and reload on each attempt.
            val flaky = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val counting = CountingLoadAggregateStore(flaky)

            businessHandler(counting).update(
                id,
                AggregateHandlerOptions(retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO })),
            ) { rename(ctx, "Final") }

            // 3 attempts = 3 fresh BufferedAggregateScope constructions = 3 load calls
            assertEquals(3, counting.loadInvocations)
            assertEquals("Final", base.load(BusinessDefinition, id.toAggregateId()).root.name)
        }

        @Test
        fun `block retry sees updated root after a real concurrent write`() {
            // First attempt:  scope loads v1, block emits rename, flush fails (concurrent write injected v2)
            // Second attempt: scope loads v2, block sees the concurrent root, emits rename again, flush succeeds.
            val base = inMemoryAggregateStore()
            val id = seedAggregate(base, name = "Initial") // v1

            val rootNamesSeenByBlock = mutableListOf<String>()

            // On the first append, inject a concurrent write (v1→v2) BEFORE delegating our append.
            // This makes our append fail with AggregateOutOfDate (expectedVersion=1, store=v2).
            val conflictingStore =
                InjectThenFailOnFirstAppendStore(base) {
                    base.append(
                        def = BusinessDefinition,
                        id = id.toAggregateId(),
                        expectedVersion = 1L,
                        newEvents = listOf(BusinessRenamed("Concurrent")),
                        metadata = EmptyEventMetadata,
                    )
                }

            businessHandler(conflictingStore).update(
                id,
                AggregateHandlerOptions(retry = AggregateRetries.aggregateConflict(maxAttempts = 3, delay = { ZERO })),
            ) {
                rootNamesSeenByBlock += root.name
                rename(ctx, "Final")
            }

            // First run saw "Initial" (v1). Retry saw "Concurrent" (v2 after the injection).
            assertEquals(listOf("Initial", "Concurrent"), rootNamesSeenByBlock)
            assertEquals("Final", base.load(BusinessDefinition, id.toAggregateId()).root.name)
            assertEquals(3L, base.load(BusinessDefinition, id.toAggregateId()).version)
        }

        @Test
        fun `create block retry does not reload - no store load on each create attempt`() {
            val base = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val counting = CountingLoadAggregateStore(
                FailFirstRetryableCreatesAggregateStore(delegate = base, failuresLeft = 2),
            )
            counting.resetLoadCount()

            businessHandler(counting).create(
                id,
                AggregateHandlerOptions(
                    retry = AggregateRetries.transientPersistence(maxAttempts = 5, delay = {
                        ZERO
                    })
                ),
            ) { createBusiness(ctx, "RetryCreate") }

            // Create block retries via flushRetry; no load calls ever happen.
            assertEquals(0, counting.loadInvocations)
        }
    }

    // ── §8 Abandon ───────────────────────────────────────────────────────────

    @Nested
    inner class Abandon {
        @Test
        fun `abandon on create scope - clears pending batches and draft root`() {
            val store = inMemoryAggregateStore()
            val id = BusinessId.randomId()
            val scope = scope(store, id, createMode = true)

            scope.emit(BusinessCreated(businessId = id, name = "Draft"), ctx.appendMetadata())
            assertTrue(scope.hasChanges)

            scope.dispose()

            assertFalse(scope.hasChanges)
        }

        @Test
        fun `abandon on update scope - clears pending batches and loaded aggregate`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store)
            val scope = scope(store, id, createMode = false)

            scope.emit(BusinessRenamed("Change"), ctx.appendMetadata())
            assertTrue(scope.hasChanges)

            scope.dispose()

            assertFalse(scope.hasChanges)
            assertNull(scope.aggregate)
            assertNull(scope.originalRoot)
        }
    }

    // ── §9 Lifecycle ─────────────────────────────────────────────────────────

    @Nested
    inner class Lifecycle {
        @Test
        fun `emit and a second flush fail after a successful flush`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store)
            val scope = scope(store, id, createMode = false)

            scope.emit(BusinessRenamed("Once"), ctx.appendMetadata())
            scope.flush()

            assertFailsWith<IllegalStateException> {
                scope.emit(BusinessRenamed("Again"), ctx.appendMetadata())
            }
            assertFailsWith<IllegalStateException> { scope.flush() }
            scope.dispose()
        }

        @Test
        fun `emit and flush fail after dispose`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store)
            val scope = scope(store, id, createMode = false)

            scope.emit(BusinessRenamed("Draft"), ctx.appendMetadata())
            scope.dispose()

            assertFailsWith<IllegalStateException> {
                scope.emit(BusinessRenamed("After"), ctx.appendMetadata())
            }
            assertFailsWith<IllegalStateException> { scope.flush() }
        }

        @Test
        fun `concurrent flush calls allow only one persist`() {
            val store = inMemoryAggregateStore()
            val id = seedAggregate(store)
            val scope = scope(store, id, createMode = false)
            scope.emit(BusinessRenamed("Race"), ctx.appendMetadata())

            val start = java.util.concurrent.CyclicBarrier(2)
            val pool = java.util.concurrent.Executors.newFixedThreadPool(2)
            val results = try {
                (1..2).map {
                    pool.submit<Result<Any?>> {
                        start.await()
                        runCatching { scope.flush() }
                    }
                }.map { it.get() }
            } finally {
                pool.shutdownNow()
            }

            assertEquals(1, results.count { it.isSuccess })
            assertEquals(1, results.count { it.isFailure })
            assertTrue(results.single { it.isFailure }.exceptionOrNull() is IllegalStateException)
        }
    }
}
