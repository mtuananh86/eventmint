package io.eventmint.eventlog.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import java.sql.Connection
import java.util.UUID
import javax.sql.DataSource

/**
 * Steps [PostgresStreamCreator] and [PostgresEventAppender] share: the transaction each write runs in,
 * and writing the events once the stream row is claimed. Not part of the public API.
 *
 * Writing the events:
 * 1. Takes `pg_advisory_xact_lock` for the log, held until commit.
 * 2. Asks [positionAllocator] for the batch of positions and inserts the `events` rows in order with one JDBC batch.
 * 3. Sends one optional `pg_notify` after the last event.
 *
 * The log lock makes writes to one log commit in position order, so a reader paging by `position > cursor`
 * cannot skip a position that commits later. [topology] picks the one lock each write takes:
 * - [EventLogTopology.PerContext]: a lock keyed by the context id. Contexts write in parallel; writes to one context run in series.
 * - [EventLogTopology.Global]: one lock keyed by [GLOBAL_LOG_KEY]. Every write runs in series.
 *
 * The lock key is a 64-bit hash of that log key, so two logs share a lock only on a hash collision, which costs waiting, not correctness.
 * Every writer claims its stream row before the log, so the two locks cannot deadlock.
 */
internal class PostgresEventLogWriter(
    private val dataSource: DataSource,
    private val topology: EventLogTopology,
    private val positionAllocator: PostgresPositionAllocator,
) {
    /**
     * Runs [block] in a new transaction and commits it.
     *
     * A failure before commit rolls the write back. A failure of [Connection.commit] is
     * [PostgresCommitFailed]: the server may already have committed. Rollback and
     * auto-commit restore failures are suppressed onto the original error.
     */
    fun <T> inTransaction(block: (Connection) -> T): T =
        dataSource.connection.use { connection ->
            val previous = connection.autoCommit
            connection.autoCommit = false
            var thrown: Throwable? = null
            try {
                val result = block(connection)
                try {
                    connection.commit()
                } catch (commitError: Throwable) {
                    cleanup(connection, commitError)
                    throw PostgresCommitFailed(result, commitError)
                }
                result
            } catch (commitFailed: PostgresCommitFailed) {
                thrown = commitFailed
                throw commitFailed
            } catch (error: Throwable) {
                cleanup(connection, error)
                thrown = error
                throw error
            } finally {
                try {
                    connection.autoCommit = previous
                } catch (restore: Throwable) {
                    thrown?.addSuppressed(restore)
                }
            }
        }

    /**
     * Looks up [eventIds] on this writer's database after a lost commit acknowledgement.
     * All ids must belong to [streamId]. A mixed result is partial.
     */
    fun resolveEventIds(
        eventIds: List<String>,
        streamId: String,
    ): PostgresEventIdResolution =
        try {
            dataSource.connection.use { connection ->
                connection.prepareStatement(PostgresEventSql.LOAD_EVENTS_BY_IDS).use { statement ->
                    statement.setArray(
                        1,
                        connection.createArrayOf("uuid", eventIds.map { java.util.UUID.fromString(it) }.toTypedArray()),
                    )
                    statement.executeQuery().use { rows ->
                        val found = mutableListOf<String>()
                        var foreignStream = false
                        while (rows.next()) {
                            found += rows.getUuid("event_id")
                            if (rows.getUuid("stream_id") != streamId) {
                                foreignStream = true
                            }
                        }
                        when {
                            found.isEmpty() -> PostgresEventIdResolution.NonePresent

                            found.size == eventIds.size &&
                                found.toSet() == eventIds.toSet() &&
                                !foreignStream -> PostgresEventIdResolution.AllPresent

                            else -> PostgresEventIdResolution.PartialPresent(found)
                        }
                    }
                }
            }
        } catch (lookup: Throwable) {
            PostgresEventIdResolution.LookupFailed(lookup)
        }

    private fun cleanup(
        connection: Connection,
        error: Throwable,
    ) {
        try {
            connection.rollback()
        } catch (rollback: Throwable) {
            error.addSuppressed(rollback)
        }
    }

    /** Rejects a caller connection in auto-commit mode, before any SQL runs. */
    fun requireTransaction(connection: Connection) {
        require(!connection.autoCommit) {
            "writing events needs an open transaction: turn off auto-commit on the connection"
        }
    }

    /** Locks the log, then allocates the batch of positions, inserts the events, then sends the optional notify. */
    fun writeEvents(
        connection: Connection,
        contextId: ContextId,
        streamId: String,
        streamType: String,
        events: List<PostgresNewEvent>,
        notifyTopic: NotificationTopic?,
        notifyPayload: String?,
    ): List<Long> {
        val logKey = logKey(contextId)
        lockLog(connection, logKey)
        val positions = positionAllocator.nextBatch(connection, logKey, events.size)
        check(positions.size == events.size) {
            "position allocator returned ${positions.size} positions for ${events.size} events"
        }
        insertEvents(connection, contextId, streamId, streamType, events, positions)
        if (notifyTopic != null) {
            notify(connection, notifyTopic, notifyPayload ?: positions.last().toString())
        }
        return positions
    }

    private fun lockLog(connection: Connection, logKey: UUID) {
        connection.prepareStatement(PostgresEventSql.LOCK_EVENT_LOG).use { statement ->
            statement.setUuid(1, logKey)
            statement.setLong(2, LOG_LOCK_NAMESPACE)
            statement.execute()
        }
    }

    private fun insertEvents(
        connection: Connection,
        contextId: ContextId,
        streamId: String,
        streamType: String,
        events: List<PostgresNewEvent>,
        positions: List<Long>,
    ) {
        connection.prepareStatement(PostgresEventSql.APPEND_EVENT).use { statement ->
            events.forEachIndexed { index, event ->
                statement.setUuid(1, event.eventId)
                statement.setUuid(2, contextId.value)
                statement.setString(3, event.type)
                statement.setLong(4, positions[index])
                statement.setUtcTimestamp(5, event.occurredAt)
                statement.setJsonb(6, event.payload)
                statement.setJsonb(7, event.metadata)
                statement.setUuid(8, streamId)
                statement.setString(9, streamType)
                statement.setUuidOrNull(10, event.createdBy)
                statement.addBatch()
            }
            statement.executeBatch()
        }
    }

    private fun notify(connection: Connection, topic: NotificationTopic, payload: String) {
        connection.prepareStatement(PostgresEventSql.NOTIFY).use { statement ->
            statement.setString(1, topic.channel)
            statement.setString(2, payload)
            statement.execute()
        }
    }

    private fun logKey(contextId: ContextId): UUID =
        when (topology) {
            EventLogTopology.PerContext -> UUID.fromString(contextId.value)
            EventLogTopology.Global -> GLOBAL_LOG_KEY
        }

    companion object {
        /**
         * Log key of the single shared log under [EventLogTopology.Global]. A fixed `uuid`, so it fits
         * `event_log_counters.log_key` beside per-context keys, which are context ids.
         * Never change it: existing counter rows and lock keys depend on it.
         */
        @JvmField
        val GLOBAL_LOG_KEY: UUID = UUID.fromString("4b1f9c2e-7a3d-4e85-b6f0-2d9c8e1a5f37")

        /**
         * Seed of the 64-bit lock key hash, so log locks stay apart from application advisory locks.
         * Never change it while writers run: two versions would lock different keys for the same log.
         */
        const val LOG_LOCK_NAMESPACE: Long = 0x45464C47
    }
}
