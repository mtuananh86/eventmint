package io.eventmint.eventlog.postgres

import io.eventmint.core.event.NotificationTopic
import org.junit.jupiter.api.Nested
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class PostgresStreamCreatorTest {
    private val order = TestContext.Order
    private val context = order.id

    /** Statements a create runs, in order, inside its own transaction. */
    @Nested
    inner class CreateTransaction {
        @Test
        fun `creator inserts the stream at the event count, then locks the log and inserts each event`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 41)
            val result = PostgresStreamCreator(db).create(newStream(eventCount = 2))

            assertEquals(PostgresAppendResult(positions = listOf(41L, 42L), streamVersion = 2), result)
            assertEquals(
                listOf(
                    PostgresEventSql.CREATE_STREAM,
                    PostgresEventSql.LOCK_EVENT_LOG,
                    PostgresEventSql.NEXT_SEQUENCE_VALUES,
                    PostgresEventSql.APPEND_EVENT,
                ),
                db.statements.map { it.sql },
            )
            val insert = db.single(PostgresEventSql.CREATE_STREAM).params
            assertEquals(UUID.fromString(context.value), insert[2])
            assertEquals(2L, insert[4])
            assertEquals(1, db.commits)
        }

        @Test
        fun `create of an existing stream is already exists and rolls back before the log lock`() {
            val db = RecordingDatabase(streamVersion = 4, firstPosition = 1)
            val stream = newStream()

            val exists = assertFailsWith<PostgresStreamAlreadyExists> { PostgresStreamCreator(db).create(stream) }

            assertEquals("stream ${context.value}/Order/${stream.streamId} already exists", exists.message)
            assertFalse(db.statements.any { it.sql == PostgresEventSql.LOCK_EVENT_LOG })
            assertTrue(db.rolledBack)
        }

        @Test
        fun `create sends one notify after the last event with its position`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 5)

            PostgresStreamCreator(db).create(newStream(eventCount = 2, notifyTopic = order.topic))

            assertEquals("6", db.single(PostgresEventSql.NOTIFY).params[2])
        }
    }

    /** Creates that join a transaction the caller owns. */
    @Nested
    inner class CallerTransaction {
        @Test
        fun `create on a caller connection joins its transaction and sends the notify`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 5)
            val connection = db.getConnection().apply { autoCommit = false }

            PostgresStreamCreator(db).create(connection, newStream(notifyTopic = order.topic))

            assertEquals("5", db.single(PostgresEventSql.NOTIFY).params[2])
            assertEquals(0, db.commits)
            assertFalse(db.rolledBack)
        }

        @Test
        fun `create on a caller connection leaves rollback to the caller when the stream exists`() {
            val db = RecordingDatabase(streamVersion = 4, firstPosition = 1)
            val connection = db.getConnection().apply { autoCommit = false }

            assertFailsWith<PostgresStreamAlreadyExists> { PostgresStreamCreator(db).create(connection, newStream()) }

            assertEquals(0, db.commits)
            assertFalse(db.rolledBack)
        }

        @Test
        fun `create on a caller connection rejects auto-commit`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 1)

            assertFailsWith<IllegalArgumentException> {
                PostgresStreamCreator(db).create(db.getConnection(), newStream())
            }
            assertTrue(db.statements.isEmpty())
        }
    }

    /** Requests rejected before any SQL runs. */
    @Nested
    inner class RequestValidation {
        @Test
        fun `create requires at least one event`() {
            assertFailsWith<IllegalArgumentException> { newStream(eventCount = 0) }
        }
    }

    /** JDBC types bound for each column of the first events. */
    @Nested
    inner class ColumnTypes {
        @Test
        fun `binds each event parameter with the java type of its column, including created_by`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 41)
            val stream = newStream()
            val event = stream.events.single()

            PostgresStreamCreator(db).create(stream)

            val insert = db.single(PostgresEventSql.APPEND_EVENT).params
            assertEquals(UUID.fromString(event.eventId), insert[1])
            assertEquals(UUID.fromString(context.value), insert[2])
            assertEquals(LocalDateTime.ofInstant(event.occurredAt, ZoneOffset.UTC), insert[5])
            assertEquals(UUID.fromString(stream.streamId), insert[8])
            assertEquals(UUID.fromString(order.createdBy), insert[10])
        }
    }

    private fun newStream(
        eventCount: Int = 1,
        notifyTopic: NotificationTopic? = null,
    ) = PostgresNewStream(
        contextId = context,
        streamId = UUID.randomUUID().toString(),
        streamType = order.streamType,
        events = testEvents(order, eventCount),
        notifyTopic = notifyTopic,
    )
}
