package io.eventmint.cqes.testing.domain.counter

import io.eventmint.core.auth.AuthContext
import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.metadata.MutableMetadata
import io.eventmint.core.retry.RetrySpecs
import io.eventmint.core.types.ids.CausationId
import io.eventmint.core.types.ids.CorrelationId
import io.eventmint.cqes.aggregate.*
import io.eventmint.cqes.handler.*
import io.eventmint.cqes.testing.support.*
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.domain.types.ids.toAggregateId
import io.eventmint.es.aggregate.repository.AggregateStore
import io.eventmint.es.aggregate.retry.AggregateRetries
import io.eventmint.es.exception.RetryablePersistenceException
import kotlinx.coroutines.runBlocking
import kotlinx.datetime.Clock
import org.junit.jupiter.api.Nested
import java.util.UUID
import kotlin.test.*
import kotlin.time.Duration.Companion.ZERO

private typealias CounterMut = MutableAggregateScope<Counter, CounterEvent, CounterId>

private fun AggregateScope<Counter, CounterEvent, CounterId>.createCounter(ctx: CommandContext? = null) {
    val ev = CounterCreated(counterId = id)
    if (ctx != null) {
        emit(ev, ctx.appendMetadata())
    } else {
        emit(ev)
    }
}

private fun AggregateScope<Counter, CounterEvent, CounterId>.increment(
    delta: Int,
    ctx: CommandContext? = null,
): AggregateScope<Counter, CounterEvent, CounterId> {
    val ev = CounterIncremented(delta = delta)
    if (ctx != null) {
        emit(ev, ctx.appendMetadata())
    } else {
        emit(ev)
    }
    return this
}

private fun counterHandler(store: AggregateStore): AggregateHandler<Counter, CounterEvent, CounterId> =
    buildAggregateHandler(
        store = store,
        definition = CounterDefinition,
    )

/**
 * Handler-focused tests (framework behaviour). Domain: [io.eventmint.cqes.testing.domain.counter].
 */
class CounterAggregateHandlerTest {
    @Nested
    inner class CreateAndStreamIdentity {
        /** Create persists events, dispatches, and returns the block value. */
        @Test
        fun `create persists a new stream and returns block result`() {
            val dispatcher = RecordingEventDispatcher()
            val store = inMemoryAggregateStore(eventDispatcher = dispatcher)

            val id = CounterId("c-1")
            val returned = counterHandler(store).create(id) {
                createCounter()
                "ok"
            }
            assertEquals("ok", returned.value)

            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(0, loaded.root.value)
            assertEquals(1L, loaded.version)
            assertEquals(1, dispatcher.dispatched.size)
            assertEquals(1, dispatcher.dispatched.single().size)
            assertEquals("CounterCreated", dispatcher.dispatched.single().single().event::class.simpleName)
        }

        /** Explicit domain id is used as the aggregate stream id. */
        @Test
        fun `create with explicit domain id matches stream`() {
            val store = inMemoryAggregateStore()

            val id = CounterId("explicit-${AggregateId.randomId().value}")
            val returned = counterHandler(store).create(id) {
                createCounter()
                id
            }
            assertEquals(id, returned.value)
            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(id, loaded.root.id)
        }
    }

    @Nested
    inner class MetadataOnAppends {
        /** Create maps CommandContext metadata to the store with normalization rules. */
        @Test
        fun `create propagates minimal framework metadata and normalized custom metadata`() {
            val baseStore = inMemoryAggregateStore()
            val recordingStore = RecordingMetadataStore(baseStore)
            val correlationId = CorrelationId.randomId()
            val causationId = CausationId.randomId()
            val ctxWithMeta = CommandContext(
                auth = AuthContext(principalId = "meta-create"),
                correlationId = correlationId,
                causationId = causationId,
                metadata = MutableMetadata.fromMap(
                    mapOf(
                        "traceId" to "trace-1",
                        "attempt" to 2,
                        "active" to true,
                        "grade" to 'A',
                        "at" to Clock.System.now(),
                        "enumVal" to TestStage.Alpha,
                        "listVal" to listOf(1, "x", true),
                        "setVal" to setOf("ops", "audit"),
                        "nested" to mapOf("enabled" to true, "level" to 3),
                    ),
                ),
            )
            val id = CounterId("c-meta-create")
            runBlocking {
                counterHandler(recordingStore).createAsync(
                    id,
                    defaultAggHandlerOptions,
                ) { createCounter(ctxWithMeta) }
            }

            val metadata = (assertNotNull(recordingStore.lastCreateMetadata) as MapEventMetadata).values
            assertEquals(correlationId.value, metadata[MetadataFields.CORRELATION_ID])
            assertEquals(causationId.value, metadata[MetadataFields.CAUSATION_ID])
            assertEquals("meta-create", metadata[MetadataFields.ACTOR_ID])
            assertEquals("trace-1", metadata["traceId"])
            assertEquals(2, metadata["attempt"])
            assertEquals("A", metadata["grade"])
            assertEquals("Alpha", metadata["enumVal"])
            assertEquals(setOf("ops", "audit"), metadata["setVal"])
            assertTrue("issuedAt" !in metadata)
            assertTrue("actorRoles" !in metadata)
            assertTrue("actorAttributes" !in metadata)
        }

        /** Immediate update append carries correlation and custom metadata. */
        @Test
        fun `immediate append propagates command metadata`() {
            val baseStore = inMemoryAggregateStore()
            val recordingStore = RecordingMetadataStore(baseStore)
            val correlationId = CorrelationId.randomId()
            val causationId = CausationId.randomId()
            val ctxWithMeta = CommandContext(
                auth = AuthContext(principalId = "meta-immediate"),
                correlationId = correlationId,
                causationId = causationId,
                metadata = MutableMetadata.fromMap(mapOf("traceId" to "trace-imm")),
            )
            val id = CounterId("c-meta-imm")
            runBlocking {
                counterHandler(recordingStore).createAsync(
                    id,
                    defaultAggHandlerOptions,
                ) { createCounter(ctxWithMeta) }
                counterHandler(recordingStore).update(id) { increment(1, ctxWithMeta) }
            }

            val metadata = (assertNotNull(recordingStore.appendMetadataBatches.lastOrNull()) as MapEventMetadata).values
            assertEquals(correlationId.value, metadata[MetadataFields.CORRELATION_ID])
            assertEquals(causationId.value, metadata[MetadataFields.CAUSATION_ID])
            assertEquals("meta-immediate", metadata[MetadataFields.ACTOR_ID])
            assertEquals("trace-imm", metadata["traceId"])
        }

        /** Staged commit append carries metadata from the update context. */
        @Test
        fun `staged commit propagates command metadata`() {
            val baseStore = inMemoryAggregateStore()
            val recordingStore = RecordingMetadataStore(baseStore)
            val correlationId = CorrelationId.randomId()
            val ctxWithMeta = CommandContext(
                auth = AuthContext(principalId = "meta-staged"),
                correlationId = correlationId,
                metadata = MutableMetadata.fromMap(mapOf("flow" to "staged")),
            )
            val id = CounterId("c-meta-stg")
            runBlocking {
                counterHandler(recordingStore).createAsync(
                    id,
                    defaultAggHandlerOptions,
                ) { createCounter(ctxWithMeta) }
                counterHandler(recordingStore).updateAsync(
                    id,
                    defaultAggHandlerOptions,
                ) {
                    increment(1, ctxWithMeta)
                }
            }

            val metadata = (assertNotNull(recordingStore.appendMetadataBatches.lastOrNull()) as MapEventMetadata).values
            assertEquals(correlationId.value, metadata[MetadataFields.CORRELATION_ID])
            assertEquals("meta-staged", metadata[MetadataFields.ACTOR_ID])
            assertEquals("staged", metadata["flow"])
        }
    }

    @Nested
    inner class MetadataValidation {
        /** Using reserved metadata keys in CommandContext is rejected. */
        @Test
        fun `reserved metadata key collision fails fast`() {
            val baseStore = inMemoryAggregateStore()
            val recordingStore = RecordingMetadataStore(baseStore)
            val ctxWithCollision = CommandContext(
                auth = AuthContext(principalId = "meta-collision"),
                metadata = MutableMetadata.fromMap(mapOf(MetadataFields.CORRELATION_ID to "override-attempt")),
            )
            val id = CounterId("c-meta-collision")
            val error = assertFailsWith<IllegalArgumentException> {
                runBlocking {
                    counterHandler(recordingStore).createAsync(
                        id,
                        defaultAggHandlerOptions,
                    ) { createCounter(ctxWithCollision) }
                }
            }
            assertTrue(error.message?.contains("reserved key") == true)
        }

        /** Unsupported metadata value types are rejected at append time. */
        @Test
        fun `unsupported custom metadata type fails fast`() {
            val baseStore = inMemoryAggregateStore()
            val recordingStore = RecordingMetadataStore(baseStore)
            val ctxWithUnsupportedMeta = CommandContext(
                auth = AuthContext(principalId = "meta-unsupported"),
                metadata = MutableMetadata.fromMap(mapOf("bad" to UnsupportedMetadataValue(1))),
            )
            val id = CounterId("c-meta-unsupported")
            val error = assertFailsWith<IllegalArgumentException> {
                runBlocking {
                    counterHandler(recordingStore).createAsync(
                        id,
                        defaultAggHandlerOptions,
                    ) { createCounter(ctxWithUnsupportedMeta) }
                }
            }
            assertTrue(error.message?.contains("Unsupported metadata value type") == true)
        }
    }

    @Nested
    inner class EmitPersistence {
        @Test
        fun `buffered update multiple emits persist in order`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-emit-buffered-multi")
            counterHandler(store).create(id) { createCounter() }

            counterHandler(store).update(id) {
                emit(CounterIncremented(delta = 1))
                emit(CounterIncremented(delta = 1))
            }
            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(2, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `update emit persists when the block returns`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-emit-scope")
            counterHandler(store).create(id) { createCounter() }
            counterHandler(store).update(id) { emit(CounterIncremented(delta = 2)) }
            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(2L, loaded.version)
            assertEquals(2, loaded.root.value)
        }
    }

    @Nested
    inner class EmitAndRootAccess {
        /** emit() with no events is illegal. */
        @Test
        fun `emit without events fails fast`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-empty-emit")
            counterHandler(store).create(id) { createCounter() }

            assertFailsWith<IllegalArgumentException> {
                counterHandler(store).update(id) {
                    emit()
                }
            }
        }

        /** Accessing root during create is not allowed. */
        @Test
        fun `root throws during create`() {
            assertFailsWith<IllegalStateException> {
                counterHandler(inMemoryAggregateStore()).create(CounterId("c-root")) {
                    @Suppress("UNUSED_VARIABLE")
                    val x = root
                }
            }
        }
    }

    @Nested
    inner class UpdateModes {
        /** Consecutive emits with the same metadata become one append at flush. */
        @Test
        fun `update block combines consecutive emits that share metadata`() {
            val base = inMemoryAggregateStore()
            val counting = CountingWritesAggregateStore(base)
            val id = CounterId("c-imm")
            counterHandler(counting).create(id) { createCounter() }

            counterHandler(counting).update(id) {
                increment(1)
                increment(2)
            }

            assertEquals(1, counting.appendInvocations)
            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(3, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        /** Separate update blocks issue separate appends. */
        @Test
        fun `separate update blocks each append`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-stg")
            counterHandler(store).create(id) { createCounter() }

            counterHandler(store).update(id) { increment(1) }
            counterHandler(store).update(id) { increment(2) }

            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(3, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `exception during update block abandons pending events`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-dis")
            counterHandler(store).create(id) { createCounter() }

            assertFailsWith<IllegalStateException> {
                counterHandler(store).update(id) {
                    increment(5)
                    error("boom")
                }
            }

            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(0, loaded.root.value)
            assertEquals(1L, loaded.version)
        }

        @Test
        fun `single block can chain increments`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-open")
            counterHandler(store).create(id) { createCounter() }

            counterHandler(store).update(id) {
                increment(1)
                increment(1)
            }

            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(2, loaded.root.value)
        }
    }

    @Nested
    inner class RetryOnConflict {
        /** withRetry replays the update after transient append conflicts. */
        @Test
        fun `withRetry replays block on AggregateOutOfDate`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val handler = counterHandler(failing)
            val opts = AggregateHandlerOptions(
                retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
            )

            handler.update(id, opts) {
                increment(1)
            }

            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(1, loaded.root.value)
        }

        @Test
        fun `handler default retry applies when call options are null`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry-default")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val handler: AggregateHandler<Counter, CounterEvent, CounterId> = buildAggregateHandler(
                store = failing,
                definition = CounterDefinition,
                defaultOptions = AggregateHandlerOptions(
                    retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
                ),
            )

            handler.update(id) { increment(1) }

            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(1, loaded.root.value)
        }

        /** updateAsync with retry survives AggregateOutOfDate. */
        @Test
        fun `updateAsync with retry replays block on AggregateOutOfDate`() = runBlocking {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry-async")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val handler = counterHandler(failing)
            val opts = AggregateHandlerOptions(
                retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
            )

            handler.updateAsync(id, opts) {
                increment(1)
            }

            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(1, loaded.root.value)
        }

        @Test
        fun `stops after maxAttempts when conflicts persist`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry-exhaust")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 10)
            val handler = counterHandler(failing)
            val opts = AggregateHandlerOptions(
                retry = AggregateRetries.aggregateConflict(maxAttempts = 2, delay = { ZERO }),
            )
            assertFailsWith<AggregateOutOfDate> {
                handler.update(id, opts) { increment(1) }
            }
        }

        @Test
        fun `does not retry non-retryable exceptions`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-retry-nr")
            counterHandler(store).create(id) { createCounter() }
            val opts = AggregateHandlerOptions(
                retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
            )
            assertFailsWith<IllegalStateException> {
                counterHandler(store).update(id, opts) {
                    increment(1)
                    error("boom")
                }
            }
        }

        @Test
        fun `RetrySpecs none disables handler default retry explicitly`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry-disabled")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val handler: AggregateHandler<Counter, CounterEvent, CounterId> = buildAggregateHandler(
                store = failing,
                definition = CounterDefinition,
                defaultOptions = AggregateHandlerOptions(
                    retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
                ),
            )

            assertFailsWith<AggregateOutOfDate> {
                handler.update(
                    id,
                    AggregateHandlerOptions(retry = RetrySpecs.none()),
                ) { increment(1) }
            }
        }

        @Test
        fun `flushRetry retries append without replaying block`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-flush-retry")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 1)
            val handler = counterHandler(failing)
            var blockRuns = 0
            val opts = AggregateHandlerOptions(
                retry = null,
                flushRetry = AggregateRetries.transientPersistence(maxAttempts = 5, delay = { ZERO }),
            )
            handler.update(id, opts) {
                blockRuns++
                increment(1)
            }
            assertEquals(1, blockRuns)
            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(1, loaded.root.value)
        }

        @Test
        fun `flushRetry survives multiple append conflicts in one flush`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-flush-retry-multi")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val handler = counterHandler(failing)
            val opts = AggregateHandlerOptions(
                retry = null,
                flushRetry = AggregateRetries.transientPersistence(maxAttempts = 8, delay = { ZERO }),
            )
            handler.update(id, opts) {
                increment(1)
                increment(1)
            }
            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(2, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `flushRetry stops after maxAttempts for persistent transient failure`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-flush-retry-exhaust")
            counterHandler(base).create(id) { createCounter() }

            val failing = FailFirstRetryableAppendsAggregateStore(delegate = base, failuresLeft = 10)
            val handler = counterHandler(failing)
            val opts = AggregateHandlerOptions(
                retry = null,
                flushRetry = AggregateRetries.transientPersistence(maxAttempts = 2, delay = { ZERO }),
            )

            assertFailsWith<RetryablePersistenceException> {
                handler.update(id, opts) { increment(1) }
            }
        }

        @Test
        fun `each retry attempt uses fresh load`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-retry-load")
            counterHandler(base).create(id) { createCounter() }

            val inner = FailFirstAppendsAggregateStore(delegate = base, failuresLeft = 2)
            val counting = CountingLoadAggregateStore(inner)
            val handler = counterHandler(counting)
            val opts = AggregateHandlerOptions(
                retry = AggregateRetries.aggregateConflict(maxAttempts = 5, delay = { ZERO }),
            )
            handler.update(id, opts) { increment(1) }
            assertTrue(
                counting.loadInvocations >= 3,
                "expected at least 3 loads (one per attempt with 2 conflicts), got ${counting.loadInvocations}",
            )
        }
    }

    @Nested
    inner class UpdateAsync {
        @Test
        fun `updateAsync batches work in one suspend block`() = runBlocking {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-begin-async")
            counterHandler(store).create(id) { createCounter() }

            counterHandler(store).updateAsync(id) {
                increment(2)
            }

            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(2, loaded.root.value)
            assertEquals(2L, loaded.version)
        }
    }

    @Nested
    inner class PerBatchFlush {
        @Test
        fun `failure on second batch leaves first batch persisted`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-partial")
            counterHandler(base).create(id) { createCounter() }
            val flaky = FailAppendAfterAggregateStore(delegate = base, appendCountBeforeFailure = 1)
            val handler = counterHandler(flaky)
            assertFailsWith<IllegalStateException> {
                handler.update(id) {
                    emit(CounterIncremented(delta = 1), MapEventMetadata(mapOf("batch" to "1")))
                    emit(CounterIncremented(delta = 1), MapEventMetadata(mapOf("batch" to "2")))
                }
            }
            val loaded = base.load(CounterDefinition, id.toAggregateId())
            assertEquals(1, loaded.root.value)
            assertEquals(2L, loaded.version)
        }
    }

    @Nested
    inner class OneShotScopes {
        private val immediateCtx = CommandContext(auth = AuthContext(principalId = "immediate-tester"))

        @Test
        fun `separate update blocks persist each increment`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-scope-once")
            counterHandler(store).create(id) { createCounter() }
            val h = counterHandler(store)
            h.update(id) { increment(1, immediateCtx) }
            assertEquals(2L, store.load(CounterDefinition, id.toAggregateId()).version)
            h.update(id) { increment(2, immediateCtx) }
            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(3, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `buffered update folds root before flush and keeps the original root`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-scope-cached-state")
            counterHandler(store).create(id) { createCounter() }
            val result = counterHandler(store).update(id) {
                increment(1, immediateCtx)
                assertEquals(1, root.value)
                assertEquals(0, originalRoot!!.value)
                increment(3, immediateCtx)
                assertEquals(4, root.value)
                assertEquals(0, originalRoot!!.value)
                root.value
            }
            assertEquals(4, result.value)
            val loaded = store.load(CounterDefinition, id.toAggregateId())
            assertEquals(4, loaded.root.value)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `create does not load the aggregate before the first emit`() {
            val base = inMemoryAggregateStore()
            val id = CounterId("c-scope-create-no-load")
            val counting = CountingLoadAggregateStore(base)
            counting.resetLoadCount()

            counterHandler(counting).create(id) { createCounter() }

            assertEquals(0, counting.loadInvocations)
        }
    }

    @Nested
    inner class HandlerContextAndWrappers {
        /** Update block may return a computed value from the aggregate. */
        @Test
        fun `update block can return a non-scope result`() {
            val store = inMemoryAggregateStore()
            val id = CounterId("c-ret")
            counterHandler(store).create(id) { createCounter() }

            val sum = counterHandler(store).update(id) {
                increment(1)
                increment(2)
                root.value
            }
            assertEquals(3, sum.value)
        }

        @Test
        fun `find returns null for missing aggregate`() {
            val handler = counterHandler(inMemoryAggregateStore())
            assertNull(handler.find(CounterId("missing-${UUID.randomUUID()}")))
        }
    }
}

private class RecordingEventDispatcher : EventDispatcher {
    val dispatched: MutableList<List<DispatchedEvent>> = mutableListOf()

    override fun dispatch(events: List<DispatchedEvent>) {
        dispatched += events
    }
}

private enum class TestStage {
    Alpha,
}

private data class UnsupportedMetadataValue(
    val n: Int,
)
