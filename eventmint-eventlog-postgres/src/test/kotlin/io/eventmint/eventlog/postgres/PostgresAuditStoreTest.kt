package io.eventmint.eventlog.postgres

import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.types.ids.AuditId
import kotlinx.datetime.Instant
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Nested
import java.util.UUID
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PostgresAuditStoreTest {
    private val db = PostgresTestDatabase.dataSource
    private val store = PostgresAuditStore(db)
    private val order = TestContext.Order

    @BeforeTest
    fun clearEventLog() {
        db.connection.use { connection ->
            connection.createStatement().use { it.execute("TRUNCATE streams, events, audits, event_log_counters") }
        }
    }

    @Nested
    inner class Writes {
        @Test
        fun `write stores an audit row without a stream and without a creator`() {
            val auditId = UUID.randomUUID().toString()
            store.write(
                encoded(
                    auditId = auditId,
                    type = "UserLoggedOut",
                    payload = """{"bytes":[1,2]}""",
                    metadata = """{"n":3}""",
                ),
            )

            val loaded = store.load(AuditId(auditId))
            assertNotNull(loaded)
            assertEquals("UserLoggedOut", loaded.type)
            assertEquals(
                Json.parseToJsonElement("""{"bytes":[1,2]}"""),
                Json.parseToJsonElement(loaded.payload),
            )
            assertEquals(
                Json.parseToJsonElement("""{"n":3}"""),
                Json.parseToJsonElement(loaded.metadata),
            )

            db.connection.use { connection ->
                connection.prepareStatement(
                    "SELECT stream_id, created_by FROM audits WHERE audit_id = ?",
                ).use { statement ->
                    statement.setObject(1, UUID.fromString(auditId))
                    statement.executeQuery().use { rows ->
                        assertTrue(rows.next())
                        assertNull(rows.getObject("stream_id"))
                        assertNull(rows.getObject("created_by"))
                    }
                }
            }
        }

        @Test
        fun `write can attach an audit row to an existing stream`() {
            val streamId = UUID.randomUUID().toString()
            PostgresStreamCreator(db).create(
                PostgresNewStream(
                    streamId = streamId,
                    contextId = order.id,
                    streamType = order.streamType,
                    events =
                        listOf(
                            PostgresNewEvent(
                                eventId = UUID.randomUUID().toString(),
                                type = order.eventType,
                                occurredAt = java.time.Instant.parse("2026-01-01T00:00:00Z"),
                                payload = """{"n":9}""",
                                createdBy = order.createdBy,
                            ),
                        ),
                ),
            )

            val auditId = UUID.randomUUID().toString()
            store.write(
                encoded(
                    auditId = auditId,
                    type = "UserLoggedIn",
                    occurredAt = Instant.parse("2026-01-01T00:01:00Z"),
                    payload = """{"n":4}""",
                ).toPostgresNewAudit(streamId = streamId, createdBy = order.createdBy),
            )

            db.connection.use { connection ->
                connection.prepareStatement(
                    "SELECT stream_id, created_by FROM audits WHERE audit_id = ?",
                ).use { statement ->
                    statement.setObject(1, UUID.fromString(auditId))
                    statement.executeQuery().use { rows ->
                        assertTrue(rows.next())
                        assertEquals(UUID.fromString(streamId), rows.getObject("stream_id"))
                        assertEquals(UUID.fromString(order.createdBy), rows.getObject("created_by"))
                    }
                }
                connection.prepareStatement("SELECT version FROM streams WHERE stream_id = ?").use { statement ->
                    statement.setObject(1, UUID.fromString(streamId))
                    statement.executeQuery().use { rows ->
                        assertTrue(rows.next())
                        assertEquals(1L, rows.getLong("version"))
                    }
                }
                connection.prepareStatement("SELECT count(*) FROM events").use { statement ->
                    statement.executeQuery().use { rows ->
                        assertTrue(rows.next())
                        assertEquals(1, rows.getInt(1))
                    }
                }
            }
        }

        @Test
        fun `write rejects a stream id that does not exist`() {
            assertFailsWith<Exception> {
                store.write(
                    encoded(
                        auditId = UUID.randomUUID().toString(),
                        type = "UserLoggedIn",
                        payload = """{"n":1}""",
                    ).toPostgresNewAudit(streamId = UUID.randomUUID().toString()),
                )
            }
        }

        @Test
        fun `blank audit type is rejected`() {
            assertFailsWith<IllegalArgumentException> {
                encoded(
                    auditId = UUID.randomUUID().toString(),
                    type = " ",
                    payload = """{"n":1}""",
                )
            }
        }
    }

    @Nested
    inner class Paging {
        @Test
        fun `load page walks audit_id order and stops when exhausted`() {
            val first = "00000000-0000-0000-0000-000000000011"
            val second = "00000000-0000-0000-0000-000000000012"
            val third = "00000000-0000-0000-0000-000000000013"
            store.write(encoded(auditId = third, type = "C", payload = """{"n":3}"""))
            store.write(encoded(auditId = first, type = "A", payload = """{"n":1}"""))
            store.write(encoded(auditId = second, type = "B", payload = """{"n":2}"""))

            val page1 = store.loadPage(PostgresAuditQuery(contextId = order.id, limit = 2))
            assertEquals(listOf(first, second), page1.items.map { it.id.value })
            val page2 = store.loadPage(PostgresAuditQuery(contextId = order.id, limit = 2), after = page1.nextCursor)
            assertEquals(listOf(third), page2.items.map { it.id.value })
            assertNull(page2.nextCursor)
        }

        @Test
        fun `load page can filter by stream id`() {
            val streamId = UUID.randomUUID().toString()
            PostgresStreamCreator(db).create(
                PostgresNewStream(
                    streamId = streamId,
                    contextId = order.id,
                    streamType = order.streamType,
                    events =
                        listOf(
                            PostgresNewEvent(
                                eventId = UUID.randomUUID().toString(),
                                type = order.eventType,
                                occurredAt = java.time.Instant.parse("2026-01-01T00:00:00Z"),
                                payload = """{"n":9}""",
                            ),
                        ),
                ),
            )
            val attached = UUID.randomUUID().toString()
            val loose = UUID.randomUUID().toString()
            store.write(
                encoded(auditId = attached, type = "OnStream", payload = """{"n":1}""")
                    .toPostgresNewAudit(streamId = streamId),
            )
            store.write(encoded(auditId = loose, type = "Loose", payload = """{"n":2}"""))

            val page = store.loadPage(PostgresAuditQuery(streamId = streamId, limit = 10))
            assertEquals(listOf(attached), page.items.map { it.id.value })
            assertNull(page.nextCursor)
        }
    }

    private fun encoded(
        auditId: String,
        type: String,
        occurredAt: Instant = Instant.parse("2026-01-01T00:00:00Z"),
        payload: String,
        metadata: String = "{}",
    ): EncodedAudit =
        EncodedAudit(
            contextId = order.id,
            id = AuditId(auditId),
            type = type,
            occurredAt = occurredAt,
            payload = payload,
            metadata = metadata,
        )
}
