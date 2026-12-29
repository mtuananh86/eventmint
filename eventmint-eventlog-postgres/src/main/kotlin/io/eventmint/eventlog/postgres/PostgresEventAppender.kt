package io.eventmint.eventlog.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import java.sql.Connection
import java.util.UUID
import javax.sql.DataSource

/**
 * Adds events to an existing stream in a single transaction. Start new streams with [PostgresStreamCreator].
 * [append] with only the [PostgresEventAppend] opens and commits its own transaction;
 * [append] with a [Connection] joins the caller's open transaction, so other writes commit or roll back with the events.
 *
 * Choosing a form:
 * - Use the form without a connection by default, when the events are the only write.
 * - Use the form with a connection only when other rows (an outbox row, a processed-command row, a read model)
 *   must commit only if the events commit.
 *
 * Caller transaction rules, also for [PostgresStreamCreator.create] with a connection:
 * 1. Load state and decide before opening the transaction. No remote calls or slow work inside it.
 * 2. Turn auto-commit off. In auto-commit mode every statement commits on its own, so the log lock would be released
 *    after one statement, and the version update and each event would commit separately. Such a connection is rejected.
 * 3. Run your other writes before the create or append. The log lock is taken inside them and held until commit,
 *    so work after them makes every other writer to the log wait longer.
 * 4. Commit straight after the create or append. The notify is delivered on commit.
 * 5. Roll back on any exception, including non-SQL ones. Never catch an error and commit: a non-SQL failure after
 *    the version update would commit the new version without its events.
 *
 * Errors:
 * - [PostgresStreamConflict]: another writer appended first. Reload, decide again, and retry with the new version.
 * - [PostgresStreamNotFound], [PostgresStreamAlreadyExists]: a wrong id or a repeated command. Retrying fails the same way.
 * - [IllegalArgumentException]: no events, or a connection in auto-commit mode.
 * - [java.sql.SQLException]: a failure before commit was rolled back as a whole. Retrying that persist is safe.
 * - [PostgresAmbiguousCommit]: the owned commit acknowledgement was lost and the event-id lookup could not
 *   prove that every row is present or absent. Do not retry until those ids are resolved on the writer database.
 *
 * [append] with only [PostgresEventAppend] resolves a lost commit acknowledgement by the event ids of that
 * write. All ids present returns the original append result. No ids present rethrows the commit failure.
 * The connection-joining form leaves commit uncertainty to the caller.
 *
 * Inside the transaction:
 * 1. Advances `streams.version` by the number of events. With [PostgresEventAppend.expectedStreamVersion] set,
 *    the update only matches that version. When it matches no row: a missing row throws [PostgresStreamNotFound],
 *    a row at another version throws [PostgresStreamConflict]. Never inserts a `streams` row.
 *    The update locks the stream row until commit, so a second writer to the same stream waits, then conflicts.
 *    Both errors are thrown before the log lock, so a failed writer never holds up other writers to the log.
 * 2. Takes the log lock, allocates a position per event, inserts each `events` row in order, and sends the optional notify.
 *    See [PostgresEventLogWriter] for the lock.
 *
 * Use the same [topology] and [positionAllocator] as the creators writing to this log.
 *
 * @param dataSource Connections for transactions the appender owns.
 * @param topology Log the positions belong to. Must match the topology readers use.
 * @param positionAllocator Source of the append positions, called while the log lock is held.
 */
class PostgresEventAppender(
    dataSource: DataSource,
    topology: EventLogTopology = EventLogTopology.PerContext,
    positionAllocator: PostgresPositionAllocator = PostgresSequenceAllocator(),
) {
    private val log = PostgresEventLogWriter(dataSource, topology, positionAllocator)

    /**
     * Appends [append] to an existing stream in its own transaction and commits it.
     * A failure before commit rolls back every row. A lost commit acknowledgement is resolved
     * by this write's event ids on the same database.
     *
     * @param append Stream, expected version, events in order, and an optional notify.
     * @return Positions assigned to the events, in order, and the stream version after the append.
     * @throws PostgresStreamNotFound When the stream does not exist.
     * @throws PostgresStreamConflict When the stream exists at a version other than [PostgresEventAppend.expectedStreamVersion].
     * @throws PostgresAmbiguousCommit When the commit outcome cannot be resolved from those event ids.
     */
    fun append(append: PostgresEventAppend): PostgresAppendResult =
        try {
            log.inTransaction { append(it, append) }
        } catch (commitFailed: PostgresCommitFailed) {
            resolveOwnedWrite(
                log = log,
                eventIds = append.events.map { it.eventId },
                streamId = append.streamId,
                commitFailed = commitFailed,
            )
        }

    /**
     * Appends [append] to an existing stream inside the caller's open transaction on [connection], so other writes
     * in that transaction commit or roll back together with the events. Neither commits nor rolls back.
     *
     * The stream row lock and the log lock are held until the caller ends the transaction, so keep it short:
     * other writers to the same log wait for it. A thrown error leaves the transaction for the caller to roll back.
     * Follow the caller transaction rules on this class.
     *
     * @param connection Connection with auto-commit off. Auto-commit would release the log lock after one statement.
     * @param append Stream, expected version, events in order, and an optional notify. The notify fires on commit.
     * @return Positions assigned to the events, in order, and the stream version after the append.
     * @throws PostgresStreamNotFound When the stream does not exist.
     * @throws PostgresStreamConflict When the stream exists at a version other than [PostgresEventAppend.expectedStreamVersion].
     * @throws IllegalArgumentException When [connection] is in auto-commit mode.
     */
    fun append(connection: Connection, append: PostgresEventAppend): PostgresAppendResult {
        log.requireTransaction(connection)
        val streamVersion = advanceStream(connection, append)
        val positions = log.writeEvents(
            connection, append.contextId, append.streamId, append.streamType,
            append.events, append.notifyTopic, append.notifyPayload,
        )
        return PostgresAppendResult(positions, streamVersion)
    }

    /**
     * Adds the event count to `streams.version`, guarded by the expected version when one is given.
     *
     * @return The new stream version.
     * @throws PostgresStreamNotFound When no `streams` row exists.
     * @throws PostgresStreamConflict When the row exists at another version.
     */
    private fun advanceStream(connection: Connection, append: PostgresEventAppend): Long {
        val expected = append.expectedStreamVersion
        val sql = if (expected == null) {
            PostgresEventSql.ADVANCE_STREAM
        } else {
            PostgresEventSql.ADVANCE_STREAM_IF_VERSION
        }
        val advanced = connection.prepareStatement(sql).use { statement ->
            statement.setLong(1, append.events.size.toLong())
            statement.setUuid(2, append.streamId)
            if (expected != null) {
                statement.setLong(3, expected)
            }
            statement.executeQuery()
                .use { rows ->
                    if (rows.next()) {
                        rows.getLong("version")
                    } else {
                        null
                    }
                }
        }

        if (advanced != null) {
            return advanced
        }
        val actual = streamVersion(connection, append.streamId)
            ?: throw PostgresStreamNotFound(append.contextId, append.streamId, append.streamType)
        throw PostgresStreamConflict(
            append.contextId,
            append.streamId,
            append.streamType,
            checkNotNull(expected),
            actual,
        )
    }

    private fun streamVersion(connection: Connection, streamId: String): Long? =
        connection.prepareStatement(PostgresEventSql.STREAM_VERSION).use { statement ->
            statement.setUuid(1, streamId)
            statement.executeQuery().use { rows ->
                if (rows.next()) rows.getLong("version") else null
            }
        }

    companion object {
        /**
         * Log key of the single shared log under [EventLogTopology.Global]. A fixed `uuid`, so it fits
         * `event_log_counters.log_key` beside per-context keys, which are context ids.
         * Never change it: existing counter rows and lock keys depend on it.
         */
        @JvmField
        val GLOBAL_LOG_KEY: UUID = PostgresEventLogWriter.GLOBAL_LOG_KEY

        /**
         * Seed of the 64-bit lock key hash, so log locks stay apart from application advisory locks.
         * Never change it while writers run: two versions would lock different keys for the same log.
         */
        const val LOG_LOCK_NAMESPACE: Long = PostgresEventLogWriter.LOG_LOCK_NAMESPACE
    }
}

/**
 * Events for one existing stream, appended together in one transaction by [PostgresEventAppender.append].
 *
 * @param contextId Context stored on each event row as `uuid`. Per-context logs use it as the log key.
 * @param streamId Aggregate id. This is the primary key of `streams`. Stored as `uuid`. The stream must exist;
 *   start new streams with [PostgresStreamCreator.create].
 * @param streamType Aggregate type copied to `events.stream_type`.
 * @param expectedStreamVersion `streams.version` the caller last read.
 *   Null skips the version check, for streams many writers append to without a consistency rule.
 *   The log lock is still taken, so readers never skip these events.
 * @param events Events in append order. Must not be empty.
 * @param notifyTopic When set, one `pg_notify` runs after the last event in the same transaction. Null skips the notify.
 * @param notifyPayload Notify payload. Null sends the last assigned position as decimal text.
 */
class PostgresEventAppend(
    val contextId: ContextId,
    val streamId: String,
    val streamType: String,
    val expectedStreamVersion: Long?,
    val events: List<PostgresNewEvent>,
    val notifyTopic: NotificationTopic? = null,
    val notifyPayload: String? = null,
) {
    init {
        require(events.isNotEmpty()) { "At least one event is required" }
    }
}
