package io.eventmint.eventlog.postgres

import io.eventmint.core.event.EventLogTopology
import org.junit.jupiter.api.Nested
import java.sql.SQLException
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.concurrent.thread
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * Concurrency and safety of [PostgresStreamCreator] and [PostgresEventAppender] against a real Postgres:
 * row locks, insert conflicts, and advisory lock ordering, which the recording fake cannot show.
 */
class PostgresWriteConcurrencyTest {
    private val db = PostgresTestDatabase.dataSource

    /** Contexts are fixed, so rows from earlier tests or runs are cleared first. */
    @BeforeTest
    fun clearEventLog() {
        db.connection.use { connection ->
            connection.createStatement().use { it.execute("TRUNCATE streams, events, audits, event_log_counters") }
        }
    }

    /** Several writers create the same stream at once. */
    @Nested
    inner class StreamCreation {
        @Test
        fun `concurrent creates of one stream id leave exactly one stream and one event`() {
            val context = TestContext.Customer
            val streamId = newId()
            val creator = PostgresStreamCreator(db)

            val outcomes = concurrently(8) { creator.create(newStream(context, streamId)) }

            assertEquals(1, outcomes.count { it.isSuccess })
            assertTrue(outcomes.filter { it.isFailure }.all { it.exceptionOrNull() is PostgresStreamAlreadyExists })
            assertEquals(1L, streamVersion(streamId))
            assertEquals(1, eventCount(streamId))
        }
    }

    /** Several writers append to one stream from the same expected version. */
    @Nested
    inner class OptimisticConcurrency {
        @Test
        fun `concurrent appends at one version let exactly one win and the rest see its version`() {
            val context = TestContext.Order
            val streamId = newId()
            val appender = PostgresEventAppender(db)
            PostgresStreamCreator(db).create(newStream(context, streamId))

            val outcomes = concurrently(8) { appender.append(append(context, streamId, 1)) }

            assertEquals(listOf(2L), outcomes.mapNotNull { it.getOrNull()?.streamVersion })
            val conflicts = outcomes.mapNotNull { it.exceptionOrNull() }
            assertEquals(7, conflicts.size)
            conflicts.forEach { conflict ->
                assertIs<PostgresStreamConflict>(conflict)
                assertEquals(1L, conflict.expectedVersion)
                assertEquals(2L, conflict.actualVersion)
            }
            assertEquals(2L, streamVersion(streamId))
            assertEquals(2, eventCount(streamId))
        }

        @Test
        fun `writers that reload and retry on conflict each land exactly once`() {
            val context = TestContext.Payment
            val streamId = newId()
            val appender = PostgresEventAppender(db)
            PostgresStreamCreator(db).create(newStream(context, streamId))

            val outcomes = concurrently(8) { appendWithRetry(appender, context, streamId) }

            assertEquals((2L..9L).toList(), outcomes.map { it.getOrThrow().streamVersion }.sorted())
            assertEquals(9L, streamVersion(streamId))
            assertEquals(9, eventCount(streamId))
        }
    }

    /** Readers paging by position while slow transactions commit out of start order. */
    @Nested
    inner class CommitOrder {
        @Test
        fun `per-context log never lets a reader skip a slow commit`() {
            val context = TestContext.Order

            val seen = readWhileWriting(listOf(context)) {
                val topology = EventLogTopology.PerContext
                writeSlowly(PostgresStreamCreator(db, topology), PostgresEventAppender(db, topology), listOf(context))
            }

            assertEquals(positions(listOf(context)), seen)
        }

        @Test
        fun `global log never lets a reader skip a slow commit across contexts`() {
            val contexts = listOf(TestContext.Order, TestContext.Product, TestContext.Customer)

            val seen = readWhileWriting(contexts) {
                val topology = EventLogTopology.Global
                writeSlowly(PostgresStreamCreator(db, topology), PostgresEventAppender(db, topology), contexts)
            }

            assertEquals(positions(contexts), seen)
        }
    }

    /** Positions handed out to concurrent writers. */
    @Nested
    inner class PositionAllocation {
        @Test
        fun `counter table allocator gives one context gapless positions under concurrency`() {
            val context = TestContext.Inventory
            val creator = PostgresStreamCreator(db, EventLogTopology.PerContext, PostgresCounterTableAllocator)
            val appender = PostgresEventAppender(db, EventLogTopology.PerContext, PostgresCounterTableAllocator)

            concurrently(8) {
                val streamId = newId()
                creator.create(newStream(context, streamId))
                repeat(5) { appender.append(append(context, streamId, it + 1L)) }
            }.forEach { it.getOrThrow() }

            assertEquals((1L..48L).toList(), positions(listOf(context)))
        }

        @Test
        fun `created and appended events store who created them`() {
            val context = TestContext.Product
            val streamId = newId()
            PostgresStreamCreator(db).create(newStream(context, streamId))
            PostgresEventAppender(db).append(append(context, streamId, 1))

            val creators = db.connection.use { connection ->
                connection.prepareStatement("SELECT created_by FROM events WHERE stream_id = ?").use { statement ->
                    statement.setObject(1, UUID.fromString(streamId))
                    statement.executeQuery().use { rows ->
                        buildList { while (rows.next()) add(rows.getString(1)) }
                    }
                }
            }

            assertEquals(listOf(context.createdBy, context.createdBy), creators)
        }

        @Test
        fun `large batch keeps order and contiguous counter positions`() {
            val context = TestContext.Inventory
            val streamId = newId()
            val creator = PostgresStreamCreator(db, EventLogTopology.PerContext, PostgresCounterTableAllocator)
            val events = List(100) { event(context) }

            val created = creator.create(
                PostgresNewStream(context.id, streamId, context.streamType, events),
            )

            assertEquals((1L..100L).toList(), created.positions)
            assertEquals((1L..100L).toList(), positions(listOf(context)))
            assertEquals(100, eventCount(streamId))
        }

        @Test
        fun `100 concurrent writes to one context keep unique increasing positions`() {
            val context = TestContext.Order
            val creator = PostgresStreamCreator(db)

            concurrently(100) {
                creator.create(newStream(context, newId()))
            }.forEach { it.getOrThrow() }

            val written = positions(listOf(context))
            assertEquals(100, written.size)
            assertEquals(written.sorted(), written)
            assertEquals(written.toSet().size, written.size)
        }

        @Test
        fun `100 concurrent writes across 10 contexts keep independent progress`() {
            val contexts = listOf(
                TestContext.Order,
                TestContext.Product,
                TestContext.Customer,
                TestContext.Business,
                TestContext.Payment,
                TestContext.Inventory,
            )
            val creator = PostgresStreamCreator(db)

            concurrently(100) { index ->
                val context = contexts[index % contexts.size]
                creator.create(newStream(context, newId()))
            }.forEach { it.getOrThrow() }

            contexts.forEach { context ->
                val written = positions(listOf(context))
                assertTrue(written.isNotEmpty())
                assertEquals(written.sorted(), written)
                assertEquals(written.toSet().size, written.size)
            }
            assertEquals(100, contexts.sumOf { positions(listOf(it)).size })
        }
    }

    /** A write fails after the stream version was already updated. */
    @Nested
    inner class FailureAndRollback {
        @Test
        fun `a writer that fails after its update rolls back and a waiting writer at the same version succeeds`() {
            val context = TestContext.Business
            val streamId = newId()
            PostgresStreamCreator(db).create(newStream(context, streamId))

            val (failure, waiter) = failWhileAnotherWaits(
                topology = EventLogTopology.PerContext,
                failing = append(context, streamId, 1),
                waiting = { PostgresEventAppender(db).append(append(context, streamId, 1)) },
            )

            assertIs<IllegalStateException>(failure)
            assertEquals(2L, waiter.getOrThrow().streamVersion)
            assertEquals(2L, streamVersion(streamId))
            assertEquals(2, eventCount(streamId))
        }

        @Test
        fun `a writer that fails holding the global log lock releases it for other contexts`() {
            val order = newId()
            val payment = newId()
            val appender = PostgresEventAppender(db, EventLogTopology.Global)
            PostgresStreamCreator(db, EventLogTopology.Global).create(newStream(TestContext.Order, order))
            PostgresStreamCreator(db, EventLogTopology.Global).create(newStream(TestContext.Payment, payment))

            val (failure, waiter) = failWhileAnotherWaits(
                topology = EventLogTopology.Global,
                failing = append(TestContext.Order, order, 1),
                waiting = { appender.append(append(TestContext.Payment, payment, 1)) },
            )

            assertIs<IllegalStateException>(failure)
            assertEquals(2L, waiter.getOrThrow().streamVersion)
            assertEquals(1L, streamVersion(order))
            assertEquals(1, eventCount(order))
        }

        @Test
        fun `an event insert that fails rolls back the version so the same version can append again`() {
            val context = TestContext.Product
            val streamId = newId()
            val first = event(context)
            val appender = PostgresEventAppender(db)
            PostgresStreamCreator(db).create(PostgresNewStream(context.id, streamId, context.streamType, listOf(first)))

            val failure = runCatching { appender.append(duplicateOf(first, context, streamId)) }.exceptionOrNull()

            assertIs<SQLException>(failure)
            assertEquals(1L, streamVersion(streamId))
            assertEquals(1, eventCount(streamId))
            assertEquals(2L, appender.append(append(context, streamId, 1)).streamVersion)
        }

        @Test
        fun `a caller transaction cannot commit an append whose event insert failed`() {
            val context = TestContext.Customer
            val streamId = newId()
            val first = event(context)
            val appender = PostgresEventAppender(db)
            PostgresStreamCreator(db).create(PostgresNewStream(context.id, streamId, context.streamType, listOf(first)))

            db.connection.use { connection ->
                connection.autoCommit = false
                assertIs<SQLException>(
                    runCatching {
                        appender.append(connection, duplicateOf(first, context, streamId))
                    }.exceptionOrNull()
                )
                runCatching { connection.commit() }
                runCatching { connection.rollback() }
            }

            assertEquals(1L, streamVersion(streamId))
            assertEquals(1, eventCount(streamId))
        }
    }

    /**
     * Runs [failing] with an allocator that pauses after the stream update and the log lock, starts [waiting],
     * waits until it blocks on a lock, then makes the allocator throw.
     *
     * @return The failing writer's error and the waiting writer's outcome.
     */
    private fun failWhileAnotherWaits(
        topology: EventLogTopology,
        failing: PostgresEventAppend,
        waiting: () -> PostgresAppendResult,
    ): Pair<Throwable?, Result<PostgresAppendResult>> {
        val holding = CountDownLatch(1)
        val release = CountDownLatch(1)
        val failingAppender = PostgresEventAppender(db, topology) { _, _ ->
            holding.countDown()
            release.await()
            throw IllegalStateException("position source unavailable")
        }
        val pool = Executors.newFixedThreadPool(2)
        try {
            val first = pool.submit<Result<PostgresAppendResult>> { runCatching { failingAppender.append(failing) } }
            assertTrue(holding.await(10, TimeUnit.SECONDS))
            val second = pool.submit<Result<PostgresAppendResult>> { runCatching(waiting) }
            awaitLockWait()
            release.countDown()
            return first.get(30, TimeUnit.SECONDS).exceptionOrNull() to second.get(30, TimeUnit.SECONDS)
        } finally {
            release.countDown()
            pool.shutdownNow()
        }
    }

    /** Waits until some session in this database is blocked on a lock. */
    private fun awaitLockWait() {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            val waiting = db.connection.use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
                    ).use { rows ->
                        rows.next()
                        rows.getInt(1)
                    }
                }
            }
            if (waiting > 0) return
            Thread.sleep(10)
        }
        error("no session waited on a lock")
    }

    /** An append whose second event reuses [existing]'s id, so its insert fails after the stream update. */
    private fun duplicateOf(existing: PostgresNewEvent, context: TestContext, streamId: String) =
        PostgresEventAppend(
            context.id, streamId, context.streamType, 1,
            listOf(
                event(context),
                PostgresNewEvent(
                    existing.eventId,
                    context.eventType,
                    existing.occurredAt,
                    existing.payload,
                    createdBy = context.createdBy,
                ),
            ),
        )

    /** Reloads the stream version and appends one event, again on every conflict. */
    private fun appendWithRetry(
        appender: PostgresEventAppender,
        context: TestContext,
        streamId: String,
    ): PostgresAppendResult {
        while (true) {
            try {
                return appender.append(append(context, streamId, streamVersion(streamId)))
            } catch (_: PostgresStreamConflict) {
            }
        }
    }

    /**
     * 8 writers append to their own streams in [contexts], each holding its transaction open a few milliseconds
     * after the append so commits overlap and finish out of start order.
     */
    private fun writeSlowly(
        creator: PostgresStreamCreator,
        appender: PostgresEventAppender,
        contexts: List<TestContext>,
    ) {
        concurrently(8) { writer ->
            val context = contexts[writer % contexts.size]
            val streamId = newId()
            creator.create(newStream(context, streamId))
            for (version in 1L..15L) {
                db.connection.use { connection ->
                    connection.autoCommit = false
                    appender.append(connection, append(context, streamId, version))
                    Thread.sleep(ThreadLocalRandom.current().nextLong(0, 4))
                    connection.commit()
                }
            }
        }.forEach { it.getOrThrow() }
    }

    /**
     * Pages `position > cursor` over [contexts] while [write] runs, then once more after it ends, the way a projector does.
     * A position that commits below the cursor is never read, so the result misses it.
     */
    private fun readWhileWriting(contexts: List<TestContext>, write: () -> Unit): List<Long> {
        val seen = mutableListOf<Long>()
        val writing = AtomicBoolean(true)
        val reader = thread {
            var cursor = 0L
            while (writing.get()) {
                cursor = readAfter(contexts, cursor, seen)
            }
            readAfter(contexts, cursor, seen)
        }
        try {
            write()
        } finally {
            writing.set(false)
            reader.join()
        }
        return seen
    }

    private fun readAfter(contexts: List<TestContext>, cursor: Long, into: MutableList<Long>): Long {
        val page = positions(contexts, after = cursor)
        into += page
        return page.lastOrNull() ?: cursor
    }

    private fun positions(contexts: List<TestContext>, after: Long = 0): List<Long> =
        db.connection.use { connection ->
            connection.prepareStatement(
                "SELECT position FROM events WHERE context_id = ANY(?) AND position > ? ORDER BY position",
            ).use { statement ->
                statement.setArray(
                    1,
                    connection.createArrayOf(
                        "uuid",
                        contexts.map {
                            UUID.fromString(it.id.value)
                        }.toTypedArray()
                    )
                )
                statement.setLong(2, after)
                statement.executeQuery().use { rows ->
                    buildList { while (rows.next()) add(rows.getLong(1)) }
                }
            }
        }

    private fun streamVersion(streamId: String): Long? =
        db.connection.use { connection ->
            connection.prepareStatement("SELECT version FROM streams WHERE stream_id = ?").use { statement ->
                statement.setObject(1, UUID.fromString(streamId))
                statement.executeQuery().use { rows -> if (rows.next()) rows.getLong(1) else null }
            }
        }

    private fun eventCount(streamId: String): Int =
        db.connection.use { connection ->
            connection.prepareStatement("SELECT count(*) FROM events WHERE stream_id = ?").use { statement ->
                statement.setObject(1, UUID.fromString(streamId))
                statement.executeQuery().use { rows ->
                    rows.next()
                    rows.getInt(1)
                }
            }
        }

    /** Runs [task] on [count] threads released together, and returns each outcome in thread order. */
    private fun <T> concurrently(count: Int, task: (Int) -> T): List<Result<T>> {
        val start = CyclicBarrier(count)
        val pool = Executors.newFixedThreadPool(count)
        try {
            val futures = (0 until count).map { index ->
                pool.submit<Result<T>> {
                    start.await()
                    runCatching { task(index) }
                }
            }
            return futures.map { it.get(60, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
        }
    }

    private fun newId() = UUID.randomUUID().toString()

    private fun event(context: TestContext) = PostgresNewEvent(
        eventId = newId(),
        type = context.eventType,
        occurredAt = Instant.now().truncatedTo(ChronoUnit.MICROS),
        payload = """{"n":1}""",
        createdBy = context.createdBy,
    )

    private fun newStream(context: TestContext, streamId: String) =
        PostgresNewStream(context.id, streamId, context.streamType, listOf(event(context)))

    private fun append(context: TestContext, streamId: String, expectedVersion: Long?) =
        PostgresEventAppend(context.id, streamId, context.streamType, expectedVersion, listOf(event(context)))
}
