package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.PostgresEventAppend
import io.eventmint.eventlog.postgres.PostgresNewEvent
import io.eventmint.eventlog.postgres.PostgresNewStream
import io.eventmint.eventlog.postgres.PostgresTestDatabase
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.delay
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

/**
 * Shared Testcontainers helpers for real Postgres projection tests.
 * Contexts come from [TestContext]. Each test truncates the log so reused containers stay isolated.
 */
internal object PostgresProjectionTestSupport {
    val db: DataSource = PostgresTestDatabase.dataSource

    fun driver(topology: EventLogTopology): PostgresProjectionDriver =
        PostgresProjectionDriver(db, topology) { row -> RecordedEvent(row.occurredAt, row.type, row.streamId) }

    fun clearLog() {
        db.connection.use { connection ->
            connection.createStatement().use {
                it.execute(
                    "TRUNCATE streams, events, audits, event_log_counters, projector_checkpoints; " +
                        "ALTER SEQUENCE events_position_seq RESTART WITH 1",
                )
            }
        }
    }

    fun streamId(context: TestContext, suffix: String): String =
        UUID.nameUUIDFromBytes("${context.id.value}-$suffix".toByteArray()).toString()

    fun createStream(
        driver: PostgresProjectionDriver,
        context: TestContext,
        count: Int,
        suffix: String = "a",
        notify: Boolean = false,
        types: List<String>? = null,
    ): String {
        val streamId = streamId(context, suffix)
        val eventTypes = types ?: List(count) { context.eventType }
        driver.creator().create(
            PostgresNewStream(
                contextId = context.id,
                streamId = streamId,
                streamType = context.streamType,
                events = eventTypes.mapIndexed { index, type ->
                    PostgresNewEvent(
                        eventId = UUID.randomUUID().toString(),
                        type = type,
                        occurredAt = Instant.now(),
                        payload = """{"n":${index + 1}}""",
                        createdBy = context.createdBy,
                    )
                },
                notifyTopic = if (notify) context.topic else null,
            ),
        )
        return streamId
    }

    fun appendEvents(
        driver: PostgresProjectionDriver,
        context: TestContext,
        streamId: String,
        count: Int,
        expectedVersion: Long,
        notify: Boolean = false,
    ) {
        driver.appender().append(
            PostgresEventAppend(
                contextId = context.id,
                streamId = streamId,
                streamType = context.streamType,
                expectedStreamVersion = expectedVersion,
                events = (1..count).map { index ->
                    PostgresNewEvent(
                        eventId = UUID.randomUUID().toString(),
                        type = context.eventType,
                        occurredAt = Instant.now(),
                        payload = """{"n":$index}""",
                        createdBy = context.createdBy,
                    )
                },
                notifyTopic = if (notify) context.topic else null,
            ),
        )
    }

    suspend fun waitUntil(condition: () -> Boolean) {
        repeat(150) {
            if (condition()) return
            delay(20.milliseconds)
        }
        assertTrue(condition(), "condition was not reached")
    }

    fun countingProjector(
        context: TestContext,
        handled: AtomicInteger,
        projectorId: ProjectorId,
        cursors: MutableList<Long> = CopyOnWriteArrayList(),
        replayFlags: MutableList<Boolean> = CopyOnWriteArrayList(),
    ) = object : Projector {
        override val definition = ProjectorDefinition(
            id = projectorId,
            contextId = context.id,
            name = context.streamType.lowercase(),
        )

        override suspend fun project(events: List<ProjectedEvent>) {
            handled.addAndGet(events.size)
            events.forEach { delivery ->
                cursors += delivery.position
                replayFlags += delivery.replay
            }
        }
    }

    class RecordedEvent(
        override val occurredAt: kotlinx.datetime.Instant,
        val type: String,
        val streamId: String,
    ) : Event
}
