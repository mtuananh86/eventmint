package io.eventmint.eventlog.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import java.sql.Connection
import javax.sql.DataSource

/**
 * Starts a new stream with its first events in a single transaction. Add later events with [PostgresEventAppender].
 * [create] with only the [PostgresNewStream] opens and commits its own transaction;
 * [create] with a [Connection] joins the caller's open transaction, so other writes commit or roll back with the events.
 *
 * Inside that transaction:
 * 1. Inserts the `streams` row at version = event count. An existing row throws [PostgresStreamAlreadyExists].
 *    The insert locks the new row until commit, so a second creator of the same id waits, then gets that error.
 *    The error is thrown before the log lock, so a failed creator never holds up other writers to the log.
 * 2. Takes the log lock, allocates a position per event, inserts each `events` row in order, and sends the optional notify.
 *    See [PostgresEventLogWriter] for the lock and [PostgresEventAppender] for the caller transaction rules.
 *
 * Use the same [topology] and [positionAllocator] as the appenders writing to this log.
 *
 * @param dataSource Connections for transactions the creator owns.
 * @param topology Log the positions belong to. Must match the topology readers use.
 * @param positionAllocator Source of the append positions, called while the log lock is held.
 */
class PostgresStreamCreator(
    dataSource: DataSource,
    topology: EventLogTopology = EventLogTopology.PerContext,
    positionAllocator: PostgresPositionAllocator = PostgresSequenceAllocator(),
) {
    private val log = PostgresEventLogWriter(dataSource, topology, positionAllocator)

    /**
     * Creates [stream] with its first events in its own transaction and commits it.
     * A failure before commit rolls back every row. A lost commit acknowledgement is resolved
     * by this write's event ids on the same database.
     *
     * @param stream New stream id and type, its first events in order, and an optional notify.
     * @return Positions assigned to the events, in order, and the stream version: the number of events.
     * @throws PostgresStreamAlreadyExists When a stream with this id already exists.
     * @throws PostgresAmbiguousCommit When the commit outcome cannot be resolved from those event ids.
     */
    fun create(stream: PostgresNewStream): PostgresAppendResult =
        try {
            log.inTransaction { create(it, stream) }
        } catch (commitFailed: PostgresCommitFailed) {
            resolveOwnedWrite(
                log = log,
                eventIds = stream.events.map { it.eventId },
                streamId = stream.streamId,
                commitFailed = commitFailed,
            )
        }

    /**
     * Creates [stream] inside the caller's open transaction on [connection], so other writes in that transaction
     * commit or roll back together with the events. Neither commits nor rolls back.
     * Follow the caller transaction rules on [PostgresEventAppender].
     *
     * @param connection Connection with auto-commit off. Auto-commit would release the log lock after one statement.
     * @param stream New stream id and type, its first events in order, and an optional notify. The notify fires on commit.
     * @return Positions assigned to the events, in order, and the stream version: the number of events.
     * @throws PostgresStreamAlreadyExists When a stream with this id already exists.
     * @throws IllegalArgumentException When [connection] is in auto-commit mode.
     */
    fun create(connection: Connection, stream: PostgresNewStream): PostgresAppendResult {
        log.requireTransaction(connection)
        val version = stream.events.size.toLong()
        val inserted = connection.prepareStatement(PostgresEventSql.CREATE_STREAM).use { statement ->
            statement.setUuid(1, stream.streamId)
            statement.setUuid(2, stream.contextId.value)
            statement.setString(3, stream.streamType)
            statement.setLong(4, version)
            statement.executeUpdate() > 0
        }
        if (!inserted) {
            throw PostgresStreamAlreadyExists(stream.contextId, stream.streamId, stream.streamType)
        }
        val positions = log.writeEvents(
            connection, stream.contextId, stream.streamId, stream.streamType,
            stream.events, stream.notifyTopic, stream.notifyPayload,
        )
        return PostgresAppendResult(positions, version)
    }
}

/**
 * A new stream and its first events, written together in one transaction by [PostgresStreamCreator.create].
 *
 * @param contextId Context stored on the stream and each event row as `uuid`. Per-context logs use it as the log key.
 * @param streamId Aggregate id. This is the primary key of `streams`. Stored as `uuid`.
 * @param streamType Aggregate type stored on `streams.type` and copied to `events.stream_type`.
 * @param events First events in order. Must not be empty. The stream starts at version = their count.
 * @param notifyTopic When set, one `pg_notify` runs after the last event in the same transaction. Null skips the notify.
 * @param notifyPayload Notify payload. Null sends the last assigned position as text.
 */
class PostgresNewStream(
    val contextId: ContextId,
    val streamId: String,
    val streamType: String,
    val events: List<PostgresNewEvent>,
    val notifyTopic: NotificationTopic? = null,
    val notifyPayload: String? = null,
) {
    init {
        require(events.isNotEmpty()) { "At least one event is required" }
    }
}
