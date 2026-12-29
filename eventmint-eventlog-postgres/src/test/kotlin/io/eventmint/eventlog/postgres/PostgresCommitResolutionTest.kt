package io.eventmint.eventlog.postgres

import io.eventmint.core.event.EventLogTopology
import org.junit.jupiter.api.Nested
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

class PostgresCommitResolutionTest {
    private val db = PostgresTestDatabase.dataSource
    private val context = TestContext.Order

    @BeforeTest
    fun clearEventLog() {
        db.connection.use { connection ->
            connection.createStatement().use { it.execute("TRUNCATE streams, events, audits, event_log_counters") }
        }
    }

    @Nested
    inner class OwnedCommit {
        @Test
        fun `lost acknowledgement after a successful commit returns the original append result`() {
            val streamId = newId()
            val created = event()
            PostgresStreamCreator(db).create(stream(streamId, created))
            val appended = event()
            val lostAck = CommitAckDataSource(db, commitBeforeThrow = true)

            val result =
                PostgresEventAppender(lostAck).append(
                    PostgresEventAppend(context.id, streamId, context.streamType, 1L, listOf(appended)),
                )

            assertEquals(2L, result.streamVersion)
            assertEquals(2, eventCount(streamId))
            assertEquals(2L, streamVersion(streamId))
        }

        @Test
        fun `lost acknowledgement with no committed rows rethrows the commit failure`() {
            val streamId = newId()
            PostgresStreamCreator(db).create(stream(streamId, event()))
            val lostAck = CommitAckDataSource(db, commitBeforeThrow = false)

            val error =
                assertFailsWith<SQLException> {
                    PostgresEventAppender(lostAck).append(
                        PostgresEventAppend(context.id, streamId, context.streamType, 1L, listOf(event())),
                    )
                }

            assertEquals("lost commit acknowledgement", error.message)
            assertEquals(1L, streamVersion(streamId))
            assertEquals(1, eventCount(streamId))
        }

        @Test
        fun `lost create acknowledgement after commit returns the original create result`() {
            val streamId = newId()
            val created = event()
            val lostAck = CommitAckDataSource(db, commitBeforeThrow = true)

            val result = PostgresStreamCreator(lostAck).create(stream(streamId, created))

            assertEquals(1L, result.streamVersion)
            assertEquals(1, eventCount(streamId))
        }

        @Test
        fun `lost create acknowledgement with no committed rows rethrows the commit failure`() {
            val streamId = newId()
            val lostAck = CommitAckDataSource(db, commitBeforeThrow = false)

            val error =
                assertFailsWith<SQLException> {
                    PostgresStreamCreator(lostAck).create(stream(streamId, event()))
                }

            assertEquals("lost commit acknowledgement", error.message)
            assertEquals(0, streamCount(streamId))
            assertEquals(0, eventCount(streamId))
        }

        @Test
        fun `partial event-id presence after a lost acknowledgement is ambiguous`() {
            val streamId = newId()
            PostgresStreamCreator(db).create(stream(streamId, event()))
            val first = event()
            val second = event()
            val lostAckThenDropOne =
                CommitAckDataSource(
                    db,
                    commitBeforeThrow = true,
                    deleteEventIdAfterCommit = second.eventId,
                )

            val error =
                assertFailsWith<PostgresAmbiguousCommit> {
                    PostgresEventAppender(lostAckThenDropOne).append(
                        PostgresEventAppend(
                            context.id,
                            streamId,
                            context.streamType,
                            1L,
                            listOf(first, second),
                        ),
                    )
                }

            assertEquals(listOf(first.eventId, second.eventId), error.eventIds)
            assertEquals(listOf(first.eventId), error.foundEventIds)
        }

        @Test
        fun `rollback failure does not mask a pre-commit write error`() {
            val streamId = newId()
            val first = event()
            PostgresStreamCreator(db).create(stream(streamId, first))
            val broken = CommitAckDataSource(db, rollbackThrows = true)

            val error =
                assertFailsWith<SQLException> {
                    PostgresEventAppender(broken).append(
                        PostgresEventAppend(
                            context.id,
                            streamId,
                            context.streamType,
                            1L,
                            listOf(duplicateOf(first)),
                        ),
                    )
                }

            assertTrue(error.suppressed.any { it.message == "rollback failed" })
            assertEquals(1L, streamVersion(streamId))
        }
    }

    @Nested
    inner class EventIdLookup {
        @Test
        fun `lookup reports all present, none present, and partial present`() {
            val streamId = newId()
            val first = event()
            val second = event()
            PostgresStreamCreator(db).create(
                PostgresNewStream(context.id, streamId, context.streamType, listOf(first, second)),
            )
            val writer = PostgresEventLogWriter(db, EventLogTopology.PerContext, PostgresSequenceAllocator())

            assertIs<PostgresEventIdResolution.AllPresent>(
                writer.resolveEventIds(listOf(first.eventId, second.eventId), streamId),
            )
            assertIs<PostgresEventIdResolution.NonePresent>(
                writer.resolveEventIds(listOf(newId()), streamId),
            )
            val partial =
                assertIs<PostgresEventIdResolution.PartialPresent>(
                    writer.resolveEventIds(listOf(first.eventId, newId()), streamId),
                )
            assertEquals(listOf(first.eventId), partial.foundEventIds)
        }

        @Test
        fun `lookup treats ids from another stream as partial`() {
            val streamId = newId()
            val otherStreamId = newId()
            val first = event()
            val other = event()
            PostgresStreamCreator(db).create(stream(streamId, first))
            PostgresStreamCreator(db).create(stream(otherStreamId, other))
            val writer = PostgresEventLogWriter(db, EventLogTopology.PerContext, PostgresSequenceAllocator())

            val partial =
                assertIs<PostgresEventIdResolution.PartialPresent>(
                    writer.resolveEventIds(listOf(other.eventId), streamId),
                )
            assertEquals(listOf(other.eventId), partial.foundEventIds)
        }

        @Test
        fun `lookup failure after a lost acknowledgement becomes ambiguous commit`() {
            val streamId = newId()
            PostgresStreamCreator(db).create(stream(streamId, event()))
            val lostAckThenLookupFail =
                CommitAckDataSource(db, commitBeforeThrow = true, failConnectionsAfter = 1)

            val error =
                assertFailsWith<PostgresAmbiguousCommit> {
                    PostgresEventAppender(lostAckThenLookupFail).append(
                        PostgresEventAppend(context.id, streamId, context.streamType, 1L, listOf(event())),
                    )
                }

            assertEquals(1, error.eventIds.size)
            assertTrue(error.foundEventIds.isEmpty())
        }
    }

    private fun stream(
        streamId: String,
        event: PostgresNewEvent,
    ) = PostgresNewStream(context.id, streamId, context.streamType, listOf(event))

    private fun event() =
        PostgresNewEvent(
            eventId = newId(),
            type = context.eventType,
            occurredAt = Instant.now().truncatedTo(ChronoUnit.MICROS),
            payload = """{"n":1}""",
            createdBy = context.createdBy,
        )

    private fun duplicateOf(existing: PostgresNewEvent) =
        PostgresNewEvent(
            eventId = existing.eventId,
            type = existing.type,
            occurredAt = existing.occurredAt,
            payload = existing.payload,
            createdBy = existing.createdBy,
        )

    private fun newId() = UUID.randomUUID().toString()

    private fun streamVersion(streamId: String): Long =
        db.connection.use { connection ->
            connection.prepareStatement("SELECT version FROM streams WHERE stream_id = ?").use { statement ->
                statement.setObject(1, UUID.fromString(streamId))
                statement.executeQuery().use { rows ->
                    rows.next()
                    rows.getLong(1)
                }
            }
        }

    private fun eventCount(streamId: String): Int =
        db.connection.use { connection ->
            connection.prepareStatement("SELECT COUNT(*) FROM events WHERE stream_id = ?").use { statement ->
                statement.setObject(1, UUID.fromString(streamId))
                statement.executeQuery().use { rows ->
                    rows.next()
                    rows.getInt(1)
                }
            }
        }

    private fun streamCount(streamId: String): Int =
        db.connection.use { connection ->
            connection.prepareStatement("SELECT COUNT(*) FROM streams WHERE stream_id = ?").use { statement ->
                statement.setObject(1, UUID.fromString(streamId))
                statement.executeQuery().use { rows ->
                    rows.next()
                    rows.getInt(1)
                }
            }
        }
}

private class CommitAckDataSource(
    private val delegate: DataSource,
    private val commitBeforeThrow: Boolean = false,
    private val rollbackThrows: Boolean = false,
    private val failConnectionsAfter: Int = Int.MAX_VALUE,
    private val deleteEventIdAfterCommit: String? = null,
) : DataSource by delegate {
    private val connections = AtomicInteger()

    override fun getConnection(): Connection {
        if (connections.incrementAndGet() > failConnectionsAfter) {
            throw SQLException("lookup connection failed")
        }
        val connection = delegate.connection
        return Proxy.newProxyInstance(
            Connection::class.java.classLoader,
            arrayOf(Connection::class.java),
        ) { _, method, args ->
            when (method.name) {
                "commit" -> {
                    if (commitBeforeThrow) {
                        invoke(connection, method, args)
                        deleteEventIdAfterCommit?.let { eventId ->
                            delegate.connection.use { cleanup ->
                                cleanup.prepareStatement("DELETE FROM events WHERE event_id = ?").use { statement ->
                                    statement.setObject(1, UUID.fromString(eventId))
                                    statement.executeUpdate()
                                }
                            }
                        }
                    }
                    throw SQLException("lost commit acknowledgement")
                }

                "rollback" -> {
                    if (rollbackThrows) {
                        throw SQLException("rollback failed")
                    }
                    invoke(connection, method, args)
                }

                else -> {
                    invoke(connection, method, args)
                }
            }
        } as Connection
    }
}

private fun invoke(
    target: Any,
    method: java.lang.reflect.Method,
    args: Array<out Any?>?,
): Any? =
    try {
        if (args == null) method.invoke(target) else method.invoke(target, *args)
    } catch (error: InvocationTargetException) {
        throw error.cause ?: error
    }
