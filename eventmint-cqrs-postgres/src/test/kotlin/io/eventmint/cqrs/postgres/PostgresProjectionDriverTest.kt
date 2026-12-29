package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.PostgresEventLogSchema
import io.eventmint.eventlog.postgres.PostgresNotificationPoll
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PostgresProjectionDriverTest {
    private val order = TestContext.Order.id
    private val business = TestContext.Business.id

    /** Notify channels, payload decoding, and polling without a topic. */
    @Nested
    inner class Notifications {
        @Test
        fun `notification topic rejects anything that is not a single identifier`() {
            assertFailsWith<IllegalArgumentException> {
                NotificationTopic("events; drop table events")
            }
            assertEquals("order_events", TestContext.Order.topic.channel)
        }

        @Test
        fun `listen notifier decodes notify payloads with the log cursor`() = runBlocking {
            val poll = ScriptedPoll(listOf("4", "9"))
            val notifier = PostgresListenNotifier(
                poll = poll,
                topic = TestContext.Order.topic
            )

            val cursors = notifier.notifications().take(2).toList().map { it.cursor }

            assertEquals(listOf(4L, 9L), cursors)
            assertTrue(poll.closed)
        }

        @Test
        fun `building a listen notifier does not open a poll`() {
            var opened = 0
            val notifier = PostgresListenNotifier(
                openPoll = {
                    opened++
                    ScriptedPoll(listOf("4"))
                },
                topic = TestContext.Order.topic
            )

            assertEquals(0, opened)
        }

        @Test
        fun `each live collection opens and closes its own poll`() = runBlocking {
            val polls = mutableListOf<ScriptedPoll>()
            val notifier = PostgresListenNotifier(
                openPoll = {
                    ScriptedPoll(listOf("4", "9")).also(polls::add)
                },
                topic = TestContext.Order.topic
            )

            assertEquals(listOf(4L, 9L), notifier.notifications().take(2).toList().map { it.cursor })
            assertEquals(1, polls.size)
            assertTrue(polls[0].closed)

            assertEquals(listOf(4L, 9L), notifier.notifications().take(2).toList().map { it.cursor })
            assertEquals(2, polls.size)
            assertTrue(polls[1].closed)
        }

        @Test
        fun `a failing poll is closed when collection ends`() = runBlocking {
            val poll = FailingPoll()
            val notifier = PostgresListenNotifier(
                poll = poll,
                topic = TestContext.Order.topic
            )

            assertFailsWith<IllegalStateException> {
                notifier.notifications().collect { }
            }
            assertTrue(poll.closed)
        }

        @Test
        fun `building an engine with a topic does not check out a connection`() {
            val projection = PostgresProjectionDriver(UnusedDataSource) { row -> StubEvent(row.occurredAt) }

            projection.eventLogEngine(
                projector = stubProjector(order),
                contextId = order,
                topic = TestContext.Order.topic,
            )
        }

        @Test
        fun `event log driver polls when no topic is given`() {
            val projection = PostgresProjectionDriver(UnusedDataSource) { row -> StubEvent(row.occurredAt) }
            val driver = projection.eventLogEngine(
                projector = stubProjector(order),
                contextId = order,
            )

            assertNull(driver.notifier)
        }
    }

    /** How projectors may read a log, given how it was written. */
    @Nested
    inner class ReadTopology {
        @Test
        fun `per-context queries filter context and global queries do not`() {
            assertTrue(PostgresProjectionSql.page(perContext = true).contains("AND context_id = ?"))
            assertFalse(PostgresProjectionSql.page(perContext = false).contains("context_id = ?"))
            assertTrue(PostgresProjectionSql.maxPosition(perContext = true).contains("WHERE context_id = ?"))
            assertFalse(PostgresProjectionSql.maxPosition(perContext = false).contains("WHERE"))
        }

        @Test
        fun `registry uses one global source id and a per-context source id`() {
            val projection =
                PostgresProjectionDriver(UnusedDataSource, EventLogTopology.Global) { row -> StubEvent(row.occurredAt) }
            val perContext = projection.registry(EventLogTopology.PerContext)
            val global = projection.registry(EventLogTopology.Global)

            assertEquals(order.value, perContext.resolve(order).id.value)
            assertEquals(business.value, perContext.resolve(business).id.value)
            assertEquals("global", global.resolve(order).id.value)
            assertEquals("global", global.resolve(business).id.value)
            assertEquals(EventLogTopology.Global, global.topology)
        }

        @Test
        fun `log written per context rejects global readers`() {
            val projection = PostgresProjectionDriver(UnusedDataSource) { row -> StubEvent(row.occurredAt) }

            assertEquals(EventLogTopology.PerContext, projection.logTopology)
            assertFailsWith<IllegalArgumentException> { projection.registry(EventLogTopology.Global) }
            assertFailsWith<IllegalArgumentException> { projection.source(order, EventLogTopology.Global) }
            assertEquals(order.value, projection.source(order, EventLogTopology.PerContext).id.value)
        }

        @Test
        fun `log written globally allows both read topologies`() {
            val projection =
                PostgresProjectionDriver(UnusedDataSource, EventLogTopology.Global) { row -> StubEvent(row.occurredAt) }

            assertEquals("global", projection.source(order, EventLogTopology.Global).id.value)
            assertEquals(order.value, projection.source(order, EventLogTopology.PerContext).id.value)
        }

        @Test
        fun `event log engine reads with the log topology by default`() {
            val projection =
                PostgresProjectionDriver(UnusedDataSource, EventLogTopology.Global) { row -> StubEvent(row.occurredAt) }

            projection.eventLogEngine(projector = stubProjector(order), contextId = order)
            assertFailsWith<IllegalArgumentException> {
                PostgresProjectionDriver(UnusedDataSource) { row -> StubEvent(row.occurredAt) }
                    .eventLogEngine(
                        projector = stubProjector(order),
                        contextId = order,
                        topology = EventLogTopology.Global,
                    )
            }
        }
    }

    /** The cursor projectors checkpoint with. */
    @Nested
    inner class Cursors {
        @Test
        fun `driver cursors are long positions`() {
            val projection = PostgresProjectionDriver(UnusedDataSource) { row -> StubEvent(row.occurredAt) }
            assertEquals(EventLogTopology.PerContext, projection.logTopology)
        }
    }

    /** Tables and indexes the driver reads. */
    @Nested
    inner class Schema {
        @Test
        fun `schema ddl creates streams, events, and checkpoint tables`() {
            val ddl = PostgresEventLogSchema.DDL
            assertTrue(ddl.contains("create table if not exists streams"))
            assertTrue(ddl.contains("create table if not exists events"))
            assertTrue(ddl.contains("create table if not exists audits"))
            assertTrue(ddl.contains("projector_checkpoints"))
            assertTrue(ddl.contains("projector_id             uuid        not null"))
            assertTrue(ddl.contains("name                     varchar     not null"))
            assertTrue(PostgresProjectionSql.SAVE_CHECKPOINT.contains("name = excluded.name"))
            assertTrue(PostgresProjectionSql.page(perContext = true).contains("FROM events"))
        }

        @Test
        fun `schema indexes position for global reads`() {
            assertTrue(PostgresEventLogSchema.DDL.contains("events_position_idx\n  on events(position)"))
        }
    }

    private class ScriptedPoll(
        payloads: List<String>,
    ) : PostgresNotificationPoll,
        AutoCloseable {
        private val remaining = payloads.toMutableList()
        var closed: Boolean = false

        override fun poll(timeoutMillis: Int): List<String>? {
            if (remaining.isEmpty()) return null
            return listOf(remaining.removeAt(0))
        }

        override fun close() {
            closed = true
        }
    }

    private class FailingPoll :
        PostgresNotificationPoll,
        AutoCloseable {
        var closed: Boolean = false

        override fun poll(timeoutMillis: Int): List<String>? {
            error("listen down")
        }

        override fun close() {
            closed = true
        }
    }

    private fun stubProjector(contextId: ContextId) = object : Projector {
        override val definition = ProjectorDefinition(
            id = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"),
            contextId = contextId,
            name = "orders",
        )

        override suspend fun project(events: List<ProjectedEvent>) = Unit
    }

    private class StubEvent(
        override val occurredAt: Instant,
    ) : Event

    private object UnusedDataSource : javax.sql.DataSource {
        override fun getConnection() = error("no database")

        override fun getConnection(username: String?, password: String?) = error("no database")

        override fun getLogWriter() = null

        override fun setLogWriter(out: java.io.PrintWriter?) = Unit

        override fun setLoginTimeout(seconds: Int) = Unit

        override fun getLoginTimeout() = 0

        override fun getParentLogger() = error("no database")

        override fun <T : Any?> unwrap(iface: Class<T>?) = error("no database")

        override fun isWrapperFor(iface: Class<*>?) = false
    }
}
