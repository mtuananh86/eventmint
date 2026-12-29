package io.eventmint.cqes.testing.framework.aggregate

import io.eventmint.core.audit.AuditIdCursor
import io.eventmint.core.audit.AuditRecord
import io.eventmint.core.audit.AuditStore
import io.eventmint.core.audit.DefaultAuditQuery
import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.page.Page
import io.eventmint.core.types.ids.AuditId
import io.eventmint.cqes.handler.buildAggregateHandler
import io.eventmint.cqes.testing.domain.counter.Counter
import io.eventmint.cqes.testing.domain.counter.CounterCreated
import io.eventmint.cqes.testing.domain.counter.CounterDefinition
import io.eventmint.cqes.testing.domain.counter.CounterEvent
import io.eventmint.cqes.testing.domain.counter.CounterId
import io.eventmint.cqes.testing.domain.counter.CounterIncremented
import io.eventmint.cqes.testing.support.inMemoryAggregateStore
import io.eventmint.domain.types.ids.toAggregateId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AuditScopeTest {
    @Test
    fun `audit without a store fails`() {
        val store = inMemoryAggregateStore()
        val handler = buildAggregateHandler<Counter, CounterEvent, CounterId>(store, CounterDefinition)
        val id = CounterId("c-audit-missing-store")
        handler.create(id) { emit(CounterCreated(counterId = id)) }

        assertFailsWith<IllegalStateException> {
            handler.update(id) { audit("LoggedOut", """{"n":1}""") }
        }
    }

    @Test
    fun `audit store write stays stream unaware`() {
        val store = inMemoryAggregateStore()
        val audits = RecordingAuditStore()
        val handler =
            buildAggregateHandler<Counter, CounterEvent, CounterId>(
                store = store,
                definition = CounterDefinition,
                auditStore = audits,
            )
        val id = CounterId("c-audit-core-write")
        handler.create(id) { emit(CounterCreated(counterId = id)) }

        handler.update(id) {
            audit("LoggedOut", """{"n":7}""", createdBy = "user-1")
        }

        assertEquals(1, audits.written.size)
        assertEquals("LoggedOut", audits.written.single().type)
        assertEquals("""{"n":7}""", audits.written.single().payload)
        assertTrue(audits.attached.isEmpty())
    }

    @Test
    fun `audit on update does not change root or version`() {
        val store = inMemoryAggregateStore()
        val audits = RecordingAuditStore()
        val handler =
            buildAggregateHandler<Counter, CounterEvent, CounterId>(
                store = store,
                definition = CounterDefinition,
                auditWrite = { audit, aggregateId, createdBy ->
                    audits.write(audit, streamId = aggregateId.value, createdBy = createdBy)
                },
            )
        val id = CounterId("c-audit-only")
        handler.create(id) { emit(CounterCreated(counterId = id)) }

        handler.update(id) {
            audit("LoggedOut", """{"n":7}""", createdBy = null)
            assertEquals(0, root.value)
        }

        val loaded = store.load(CounterDefinition, id.toAggregateId())
        assertEquals(0, loaded.root.value)
        assertEquals(1L, loaded.version)
        assertEquals(1, audits.written.size)
        assertEquals("LoggedOut", audits.written.single().type)
        assertEquals(id.value, audits.attached.single().streamId)
        assertNull(audits.attached.single().createdBy)
        assertEquals("""{"n":7}""", audits.written.single().payload)
    }

    @Test
    fun `audit after emit keeps the domain version change and writes the audit`() {
        val store = inMemoryAggregateStore()
        val audits = RecordingAuditStore()
        val handler =
            buildAggregateHandler<Counter, CounterEvent, CounterId>(
                store = store,
                definition = CounterDefinition,
                auditWrite = { audit, aggregateId, createdBy ->
                    audits.write(audit, streamId = aggregateId.value, createdBy = createdBy)
                },
            )
        val id = CounterId("c-audit-with-event")
        handler.create(id) { emit(CounterCreated(counterId = id)) }

        handler.update(id) {
            emit(CounterIncremented(delta = 2))
            audit("IncrementAudited", """{"n":2}""")
        }

        val loaded = store.load(CounterDefinition, id.toAggregateId())
        assertEquals(2, loaded.root.value)
        assertEquals(2L, loaded.version)
        assertEquals(1, audits.written.size)
        assertTrue(audits.written.single().id.value.isNotBlank())
        assertEquals(id.value, audits.attached.single().streamId)
    }
}

private data class AttachedAuditWrite(
    val audit: EncodedAudit,
    val streamId: String,
    val createdBy: String?,
)

private class RecordingAuditStore : AuditStore<AuditIdCursor, DefaultAuditQuery> {
    val written = mutableListOf<EncodedAudit>()
    val attached = mutableListOf<AttachedAuditWrite>()

    override fun write(audit: EncodedAudit) {
        written += audit
    }

    fun write(
        audit: EncodedAudit,
        streamId: String,
        createdBy: String?,
    ) {
        written += audit
        attached += AttachedAuditWrite(audit, streamId, createdBy)
    }

    override fun load(id: AuditId): AuditRecord? = null

    override fun loadPage(
        query: DefaultAuditQuery,
        after: AuditIdCursor?,
    ): Page<AuditRecord, AuditIdCursor> = Page(items = emptyList(), nextCursor = null)
}
