package io.eventmint.eventlog.postgres

import io.eventmint.core.event.EventLogTopology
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

class PostgresEventAppenderTest {
    private val order = TestContext.Order
    private val context = order.id

    /** Statements an append runs, in order, inside its own transaction. */
    @Nested
    inner class AppendTransaction {
        @Test
        fun `appender advances the stream, locks the log, then allocates and inserts the batch`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 41)

            PostgresEventAppender(db).append(append(expectedVersion = 0, eventCount = 2))

            assertEquals(
                listOf(
                    PostgresEventSql.ADVANCE_STREAM_IF_VERSION,
                    PostgresEventSql.LOCK_EVENT_LOG,
                    PostgresEventSql.NEXT_SEQUENCE_VALUES,
                    PostgresEventSql.APPEND_EVENT,
                ),
                db.statements.map { it.sql },
            )
            assertEquals(listOf<Any?>(41L, 42L), db.single(PostgresEventSql.APPEND_EVENT).batches.map { it[4] })
            assertTrue(db.committed)
        }

        @Test
        fun `several events share one transaction and get increasing positions`() {
            val db = RecordingDatabase(streamVersion = 3, firstPosition = 41)

            val result = PostgresEventAppender(db).append(append(expectedVersion = 3, eventCount = 3))

            assertEquals(PostgresAppendResult(positions = listOf(41L, 42L, 43L), streamVersion = 6), result)
            assertEquals(43L, result.lastPosition)
            assertEquals(listOf<Any?>(41L, 42L, 43L), db.single(PostgresEventSql.APPEND_EVENT).batches.map { it[4] })
            assertEquals(3L, db.single(PostgresEventSql.ADVANCE_STREAM_IF_VERSION).params[1])
            assertEquals(1, db.commits)
        }

        @Test
        fun `null expected version appends without a version check but still locks the log`() {
            val db = RecordingDatabase(streamVersion = 9, firstPosition = 7)

            val result = PostgresEventAppender(db).append(append(expectedVersion = null, eventCount = 2))

            assertEquals(11L, result.streamVersion)
            assertFalse(db.statements.any { it.sql == PostgresEventSql.ADVANCE_STREAM_IF_VERSION })
            assertEquals(1, db.all(PostgresEventSql.ADVANCE_STREAM).size)
            assertEquals(1, db.all(PostgresEventSql.LOCK_EVENT_LOG).size)
        }
    }

    /** The guarded update and the errors it maps to. */
    @Nested
    inner class VersionCheck {
        @Test
        fun `version check is the guarded update and passes the expected version`() {
            val db = RecordingDatabase(streamVersion = 3, firstPosition = 1)

            PostgresEventAppender(db).append(append(expectedVersion = 3))

            val advance = db.single(PostgresEventSql.ADVANCE_STREAM_IF_VERSION)
            assertEquals(3L, advance.params[3])
            assertTrue(PostgresEventSql.ADVANCE_STREAM_IF_VERSION.contains("WHERE stream_id = ? AND version = ?"))
            assertTrue(PostgresEventSql.ADVANCE_STREAM_IF_VERSION.contains("RETURNING version"))
        }

        @Test
        fun `version conflict reports the stored version and rolls back before the log lock`() {
            val db = RecordingDatabase(streamVersion = 5, firstPosition = 1)

            val conflict = assertFailsWith<PostgresStreamConflict> {
                PostgresEventAppender(db).append(append(expectedVersion = 4))
            }

            assertEquals(4L, conflict.expectedVersion)
            assertEquals(5L, conflict.actualVersion)
            assertFalse(db.statements.any { it.sql == PostgresEventSql.LOCK_EVENT_LOG })
            assertFalse(db.statements.any { it.sql == PostgresEventSql.APPEND_EVENT })
            assertTrue(db.rolledBack)
        }

        @Test
        fun `conflict message says the stream is out of date`() {
            val db = RecordingDatabase(streamVersion = 5, firstPosition = 1)
            val append = append(expectedVersion = 4)

            val conflict = assertFailsWith<PostgresStreamConflict> { PostgresEventAppender(db).append(append) }

            assertEquals(
                "stream ${context.value}/Order/${append.streamId} is out of date: version is 5, expected 4",
                conflict.message,
            )
        }

        @Test
        fun `append to a missing stream is not found, not a conflict`() {
            val db = RecordingDatabase(streamVersion = null, firstPosition = 1)
            val append = append(expectedVersion = 3)

            val missing = assertFailsWith<PostgresStreamNotFound> { PostgresEventAppender(db).append(append) }

            assertEquals(append.streamId, missing.streamId)
            assertEquals("stream ${context.value}/Order/${append.streamId} does not exist", missing.message)
            assertFalse(db.statements.any { it.sql == PostgresEventSql.LOCK_EVENT_LOG })
            assertTrue(db.rolledBack)
        }

        @Test
        fun `append never inserts a stream row, even with expected version zero or null`() {
            for (expected in listOf(0L, null)) {
                val db = RecordingDatabase(streamVersion = null, firstPosition = 1)

                assertFailsWith<PostgresStreamNotFound> {
                    PostgresEventAppender(db).append(append(expectedVersion = expected))
                }

                assertFalse(db.statements.any { it.sql == PostgresEventSql.CREATE_STREAM })
            }
        }
    }

    /** Writes that join a transaction the caller owns. */
    @Nested
    inner class CallerTransaction {
        @Test
        fun `append on a caller connection joins its transaction without committing`() {
            val db = RecordingDatabase(streamVersion = 2, firstPosition = 30)
            val connection = db.getConnection().apply { autoCommit = false }

            val result = PostgresEventAppender(db).append(connection, append(expectedVersion = 2, eventCount = 2))

            assertEquals(PostgresAppendResult(positions = listOf(30L, 31L), streamVersion = 4), result)
            assertEquals(1, db.all(PostgresEventSql.APPEND_EVENT).size)
            assertEquals(2, db.single(PostgresEventSql.APPEND_EVENT).batches.size)
            assertEquals(0, db.commits)
            assertFalse(db.rolledBack)
        }

        @Test
        fun `append on a caller connection leaves rollback to the caller on conflict`() {
            val db = RecordingDatabase(streamVersion = 5, firstPosition = 1)
            val connection = db.getConnection().apply { autoCommit = false }

            assertFailsWith<PostgresStreamConflict> {
                PostgresEventAppender(db).append(connection, append(expectedVersion = 4))
            }

            assertEquals(0, db.commits)
            assertFalse(db.rolledBack)
        }

        @Test
        fun `append on a caller connection rejects auto-commit`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 1)

            assertFailsWith<IllegalArgumentException> {
                PostgresEventAppender(db).append(db.getConnection(), append(expectedVersion = 0))
            }
            assertTrue(db.statements.isEmpty())
        }
    }

    /** Requests rejected before any SQL runs. */
    @Nested
    inner class RequestValidation {
        @Test
        fun `append requires at least one event`() {
            assertFailsWith<IllegalArgumentException> { append(expectedVersion = 0, eventCount = 0) }
        }
    }

    /** JDBC types bound for each column. */
    @Nested
    inner class ColumnTypes {
        @Test
        fun `binds each parameter with the java type of its column`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 41)
            val append = append(expectedVersion = 0)
            val event = append.events.single()

            PostgresEventAppender(db).append(append)

            val insert = db.single(PostgresEventSql.APPEND_EVENT).params
            assertEquals(UUID.fromString(event.eventId), insert[1])
            assertEquals(UUID.fromString(context.value), insert[2])
            assertEquals(LocalDateTime.ofInstant(event.occurredAt, ZoneOffset.UTC), insert[5])
            assertEquals(UUID.fromString(append.streamId), insert[8])
            assertEquals(UUID.fromString(order.createdBy), insert[10])
            assertEquals(
                UUID.fromString(append.streamId),
                db.single(PostgresEventSql.ADVANCE_STREAM_IF_VERSION).params[2],
            )
            assertTrue(db.single(PostgresEventSql.LOCK_EVENT_LOG).params[1] is UUID)
            assertTrue(PostgresEventSql.LOCK_EVENT_LOG.contains("hashtextextended(?::text, ?)"))
        }
    }

    /** The advisory lock each topology takes on the log. */
    @Nested
    inner class LogLock {
        @Test
        fun `per-context topology locks one log per context`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 1)

            PostgresEventAppender(db, EventLogTopology.PerContext).append(append(expectedVersion = 0))

            val lock = db.single(PostgresEventSql.LOCK_EVENT_LOG)
            assertEquals(UUID.fromString(context.value), lock.params[1])
            assertEquals(PostgresEventAppender.LOG_LOCK_NAMESPACE, lock.params[2])
        }

        @Test
        fun `global topology locks one shared log`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 1)

            PostgresEventAppender(db, EventLogTopology.Global).append(append(expectedVersion = 0))

            val lock = db.single(PostgresEventSql.LOCK_EVENT_LOG)
            assertEquals(PostgresEventAppender.GLOBAL_LOG_KEY, lock.params[1])
            assertEquals(PostgresEventAppender.LOG_LOCK_NAMESPACE, lock.params[2])
        }

        @Test
        fun `two contexts lock separate keys per context and one key globally`() {
            val other = TestContext.Product

            fun lockedKeys(topology: EventLogTopology): List<Any?> {
                val db = RecordingDatabase(streamVersion = 0, firstPosition = 1)
                val appender = PostgresEventAppender(db, topology)
                appender.append(append(expectedVersion = 0))
                appender.append(append(expectedVersion = 0, of = other))
                return db.all(PostgresEventSql.LOCK_EVENT_LOG).map { it.params[1] }
            }

            assertEquals(
                listOf<Any?>(UUID.fromString(context.value), UUID.fromString(other.id.value)),
                lockedKeys(EventLogTopology.PerContext),
            )
            assertEquals(
                listOf<Any?>(PostgresEventAppender.GLOBAL_LOG_KEY, PostgresEventAppender.GLOBAL_LOG_KEY),
                lockedKeys(EventLogTopology.Global),
            )
        }

        @Test
        fun `global log key is a fixed non-trivial uuid`() {
            val key = PostgresEventAppender.GLOBAL_LOG_KEY

            assertEquals("4b1f9c2e-7a3d-4e85-b6f0-2d9c8e1a5f37", key.toString())
            assertTrue(key.mostSignificantBits != 0L && key !in (0L..2L).map { UUID(0L, it) })
        }
    }

    /** The optional notify sent after the last event. */
    @Nested
    inner class Notify {
        @Test
        fun `one notify after the last event sends its position unless a payload is given`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 7)
            val appender = PostgresEventAppender(db)

            appender.append(append(expectedVersion = 0, eventCount = 2, notifyTopic = order.topic))
            appender.append(append(expectedVersion = 0, notifyTopic = order.topic, notifyPayload = "custom"))

            assertEquals(PostgresEventSql.NOTIFY, db.statements[4].sql)
            assertEquals(PostgresEventSql.APPEND_EVENT, db.statements[3].sql)
            assertEquals(listOf<Any?>("8", "custom"), db.all(PostgresEventSql.NOTIFY).map { it.params[2] })
        }
    }

    /** The built-in sources of event positions. */
    @Nested
    inner class PositionAllocators {
        @Test
        fun `sequence allocator reads the configured sequence`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 12)

            val position = db.getConnection().use {
                PostgresSequenceAllocator("orders_seq").next(it, UUID.fromString(context.value))
            }

            assertEquals(12L, position)
            assertEquals("orders_seq", db.single(PostgresEventSql.NEXT_SEQUENCE_VALUE).params[1])
        }

        @Test
        fun `counter table allocator increments the row of the log key`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 3)

            PostgresEventAppender(db, EventLogTopology.Global, PostgresCounterTableAllocator)
                .append(append(expectedVersion = 0))

            assertEquals(
                PostgresEventAppender.GLOBAL_LOG_KEY,
                db.single(PostgresEventSql.NEXT_COUNTER_VALUES).params[1],
            )
            assertEquals(3L, db.single(PostgresEventSql.APPEND_EVENT).batches.single()[4])
        }

        @Test
        fun `counter table allocator binds a per-context log key as the context uuid`() {
            val db = RecordingDatabase(streamVersion = 0, firstPosition = 1)

            PostgresEventAppender(db, EventLogTopology.PerContext, PostgresCounterTableAllocator)
                .append(append(expectedVersion = 0))

            assertEquals(UUID.fromString(context.value), db.single(PostgresEventSql.NEXT_COUNTER_VALUES).params[1])
        }
    }

    /** DDL the writers depend on. */
    @Nested
    inner class Schema {
        @Test
        fun `schema creates the default sequence, the counter table, and the created_by column`() {
            val ddl = PostgresEventLogSchema.DDL
            assertTrue(ddl.contains("create sequence if not exists ${PostgresSequenceAllocator.DEFAULT_SEQUENCE}"))
            assertTrue(ddl.contains("create table if not exists event_log_counters"))
            assertTrue(ddl.contains("log_key        uuid        not null primary key"))
            assertTrue(ddl.contains("created_by      uuid        null"))
            assertTrue(ddl.contains("create table if not exists audits"))
            assertTrue(PostgresEventSql.NEXT_COUNTER_VALUE.contains("ON CONFLICT (log_key) DO UPDATE"))
            assertTrue(PostgresEventSql.NEXT_COUNTER_VALUES.contains("ON CONFLICT (log_key) DO UPDATE"))
            assertTrue(PostgresEventSql.LOCK_EVENT_LOG.contains("pg_advisory_xact_lock(hashtextextended(?::text, ?))"))
        }
    }

    private fun append(
        expectedVersion: Long?,
        eventCount: Int = 1,
        notifyTopic: NotificationTopic? = null,
        notifyPayload: String? = null,
        of: TestContext = order,
    ) = PostgresEventAppend(
        contextId = of.id,
        streamId = UUID.randomUUID().toString(),
        streamType = of.streamType,
        expectedStreamVersion = expectedVersion,
        events = events(eventCount),
        notifyTopic = notifyTopic,
        notifyPayload = notifyPayload,
    )

    private fun events(count: Int) = testEvents(order, count)
}
