package io.eventmint.es.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import io.eventmint.core.page.Page
import io.eventmint.core.page.pageFromLookahead
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.domain.StreamRecord
import io.eventmint.es.event.repository.EventAppendResult
import io.eventmint.es.event.repository.EventStore
import io.eventmint.es.exception.AmbiguousCommitException
import io.eventmint.eventlog.postgres.PostgresAmbiguousCommit
import io.eventmint.eventlog.postgres.PostgresAppendResult
import io.eventmint.eventlog.postgres.PostgresEventAppend
import io.eventmint.eventlog.postgres.PostgresEventAppender
import io.eventmint.eventlog.postgres.PostgresEventRow
import io.eventmint.eventlog.postgres.PostgresNewEvent
import io.eventmint.eventlog.postgres.PostgresNewStream
import io.eventmint.eventlog.postgres.PostgresPositionAllocator
import io.eventmint.eventlog.postgres.PostgresSequenceAllocator
import io.eventmint.eventlog.postgres.PostgresStreamAlreadyExists
import io.eventmint.eventlog.postgres.PostgresStreamConflict
import io.eventmint.eventlog.postgres.PostgresStreamCreator
import io.eventmint.eventlog.postgres.PostgresStreamNotFound
import io.eventmint.eventlog.postgres.getKotlinInstant
import io.eventmint.eventlog.postgres.getUuid
import io.eventmint.eventlog.postgres.setUuid
import io.eventmint.eventlog.postgres.toPostgresEventRow
import kotlinx.datetime.Instant
import java.sql.ResultSet
import java.util.UUID
import javax.sql.DataSource

/**
 * Postgres [EventStore] over the shared `streams` / `events` log.
 *
 * Reads load one aggregate stream by `stream_id`. [loadEventsPage] reads that stream with a
 * `LIMIT` so current-state fold can consume one page at a time. [loadEvents] still materializes
 * every row for that stream into a list. Writes go through [PostgresStreamCreator] and [PostgresEventAppender], so this
 * store uses the same version check, log lock, position allocator, and optional `NOTIFY` as CQRS projectors.
 *
 * Use the same [topology] and [positionAllocator] as every other writer and reader of this log.
 * Ids stored in `uuid` columns must be UUID strings: aggregate id, event id, context id, and created-by when present.
 *
 * @param dataSource Connections for stream reads. Writers open their own connections unless a caller transaction is added later.
 * @param createdBy Resolves `events.created_by` for each encoded event. Null leaves the column empty.
 * @param topology Log the positions belong to. Must match the topology projectors read with.
 * @param positionAllocator Source of each position. Use the same allocator as the other writers of this log.
 * @param notifyTopic When set, writers `pg_notify` this channel after the last event. Null skips the notify.
 */
class PostgresEventStore(
    private val dataSource: DataSource,
    private val createdBy: PostgresCreatedByResolver = PostgresCreatedByResolver.none(),
    topology: EventLogTopology = EventLogTopology.PerContext,
    positionAllocator: PostgresPositionAllocator = PostgresSequenceAllocator(),
    private val notifyTopic: NotificationTopic? = null,
) : EventStore {
    private val creator = PostgresStreamCreator(dataSource, topology, positionAllocator)
    private val appender = PostgresEventAppender(dataSource, topology, positionAllocator)

    override fun loadStream(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): StreamRecord? {
        requireUuid(aggregateId.value, "aggregateId")
        return dataSource.connection.use { connection ->
            connection.prepareStatement(PostgresEventStoreSql.LOAD_STREAM).use { statement ->
                statement.setUuid(1, aggregateId.value)
                statement.setString(2, aggregateType.name())
                statement.executeQuery().use { rows ->
                    if (!rows.next()) null else rows.toStreamRecord()
                }
            }
        }
    }

    override fun loadEvents(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): List<StreamEventRecord> =
        queryEvents(PostgresEventStoreSql.LOAD_EVENTS, aggregateId, aggregateType)

    override fun loadEventsPage(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        limit: Int,
        after: Long?,
    ): Page<StreamEventRecord, Long> {
        require(limit > 0) { "limit must be greater than 0" }
        requireUuid(aggregateId.value, "aggregateId")
        return dataSource.connection.use { connection ->
            if (after == null) {
                connection.prepareStatement(PostgresEventStoreSql.LOAD_EVENTS_PAGE).use { statement ->
                    statement.setUuid(1, aggregateId.value)
                    statement.setString(2, aggregateType.name())
                    statement.setInt(3, limit + 1)
                    statement.executeQuery().use { rows ->
                        pageFromLookahead(rows.toStreamEvents(aggregateId, aggregateType), limit) { it.position }
                    }
                }
            } else {
                connection.prepareStatement(PostgresEventStoreSql.LOAD_EVENTS_PAGE_AFTER).use { statement ->
                    statement.setUuid(1, aggregateId.value)
                    statement.setString(2, aggregateType.name())
                    statement.setLong(3, after)
                    statement.setInt(4, limit + 1)
                    statement.executeQuery().use { rows ->
                        pageFromLookahead(rows.toStreamEvents(aggregateId, aggregateType), limit) { it.position }
                    }
                }
            }
        }
    }

    override fun loadStreamEvent(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        eventId: EventId,
    ): StreamEventRecord? {
        requireUuid(aggregateId.value, "aggregateId")
        requireUuid(eventId.value, "eventId")
        return dataSource.connection.use { connection ->
            connection.prepareStatement(PostgresEventStoreSql.LOAD_STREAM_EVENT).use { statement ->
                statement.setUuid(1, aggregateId.value)
                statement.setString(2, aggregateType.name())
                statement.setUuid(3, eventId.value)
                statement.executeQuery().use { rows ->
                    if (!rows.next()) {
                        null
                    } else {
                        rows.toPostgresEventRow().toStreamEventRecord(aggregateId, aggregateType)
                    }
                }
            }
        }
    }

    override fun loadEventsAfterPosition(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        exclusiveMinPosition: Long,
    ): List<StreamEventRecord> {
        requireUuid(aggregateId.value, "aggregateId")
        return dataSource.connection.use { connection ->
            connection.prepareStatement(PostgresEventStoreSql.LOAD_EVENTS_AFTER_POSITION).use { statement ->
                statement.setUuid(1, aggregateId.value)
                statement.setString(2, aggregateType.name())
                statement.setLong(3, exclusiveMinPosition)
                statement.executeQuery().use { rows ->
                    rows.toStreamEvents(aggregateId, aggregateType)
                }
            }
        }
    }

    /**
     * Appends through [PostgresEventAppender]. Each encoded event already carries its own
     * [EncodedEvent.occurredAt]; [occurredAt] is the batch time from [EventStore] and is not stored separately.
     */
    override fun append(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        expectedAggregateVersion: Long,
        encodedEvents: List<EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult {
        require(encodedEvents.isNotEmpty()) { "At least one event is required" }
        val contextId = encodedEvents.sharedContext()
        val result = try {
            appender.append(
                PostgresEventAppend(
                    contextId = contextId,
                    streamId = requireUuid(aggregateId.value, "aggregateId"),
                    streamType = aggregateType.name(),
                    expectedStreamVersion = expectedAggregateVersion,
                    events = encodedEvents.toNewEvents(),
                    notifyTopic = notifyTopic,
                ),
            )
        } catch (conflict: PostgresStreamConflict) {
            throw AggregateOutOfDate(
                id = aggregateId,
                expectedVersion = conflict.expectedVersion,
                actualVersion = conflict.actualVersion,
                cause = conflict,
            )
        } catch (missing: PostgresStreamNotFound) {
            throw AggregateNotFound(aggregateId, missing)
        } catch (ambiguous: PostgresAmbiguousCommit) {
            throw AmbiguousCommitException(
                eventIds = encodedEvents.map { it.id },
                message = "Append commit outcome is unknown for aggregate ${aggregateId.value}",
                cause = ambiguous,
            )
        }
        return result.toEventAppendResult(encodedEvents, aggregateId, aggregateType)
    }

    /**
     * Creates through [PostgresStreamCreator]. Each encoded event already carries its own
     * [EncodedEvent.occurredAt]; [occurredAt] is the batch time from [EventStore] and is not stored separately.
     */
    override fun createStream(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        encodedEvents: List<EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult {
        require(encodedEvents.isNotEmpty()) { "At least one event is required" }
        val contextId = encodedEvents.sharedContext()
        val result = try {
            creator.create(
                PostgresNewStream(
                    contextId = contextId,
                    streamId = requireUuid(aggregateId.value, "aggregateId"),
                    streamType = aggregateType.name(),
                    events = encodedEvents.toNewEvents(),
                    notifyTopic = notifyTopic,
                ),
            )
        } catch (exists: PostgresStreamAlreadyExists) {
            throw AggregateAlreadyExists(aggregateId, exists)
        } catch (ambiguous: PostgresAmbiguousCommit) {
            throw AmbiguousCommitException(
                eventIds = encodedEvents.map { it.id },
                message = "Create commit outcome is unknown for aggregate ${aggregateId.value}",
                cause = ambiguous,
            )
        }
        return result.toEventAppendResult(encodedEvents, aggregateId, aggregateType)
    }

    private fun queryEvents(
        sql: String,
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): List<StreamEventRecord> {
        requireUuid(aggregateId.value, "aggregateId")
        return dataSource.connection.use { connection ->
            connection.prepareStatement(sql).use { statement ->
                statement.setUuid(1, aggregateId.value)
                statement.setString(2, aggregateType.name())
                statement.executeQuery().use { rows ->
                    rows.toStreamEvents(aggregateId, aggregateType)
                }
            }
        }
    }

    private fun List<EncodedEvent>.toNewEvents(): List<PostgresNewEvent> =
        map { event ->
            PostgresNewEvent(
                eventId = requireUuid(event.id.value, "eventId"),
                type = event.type,
                occurredAt = event.occurredAt.toJavaInstant(),
                payload = event.payload,
                createdBy = createdBy.createdBy(event)?.let { requireUuid(it, "createdBy") },
                metadata = event.metadata,
            )
        }

    private fun PostgresAppendResult.toEventAppendResult(
        encodedEvents: List<EncodedEvent>,
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): EventAppendResult {
        require(positions.size == encodedEvents.size) {
            "inserted row count ${positions.size} != appended events ${encodedEvents.size}"
        }
        val appended = encodedEvents.zip(positions) { event, position ->
            StreamEventRecord(
                id = event.id,
                type = event.type,
                contextId = event.contextId,
                occurredAt = event.occurredAt,
                position = position,
                payload = event.payload,
                metadata = event.metadata,
                streamId = aggregateId,
                streamType = aggregateType,
            )
        }
        return EventAppendResult(appendedEvents = appended, newAggregateVersion = streamVersion)
    }

    private fun PostgresEventRow.toStreamEventRecord(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): StreamEventRecord =
        StreamEventRecord(
            id = EventId(eventId),
            type = type,
            contextId = ContextId(contextId),
            occurredAt = occurredAt,
            position = position,
            payload = payload,
            metadata = metadata,
            streamId = aggregateId,
            streamType = aggregateType,
        )

    private fun ResultSet.toStreamEvents(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): List<StreamEventRecord> {
        val events = mutableListOf<StreamEventRecord>()
        while (next()) {
            events += toPostgresEventRow().toStreamEventRecord(aggregateId, aggregateType)
        }
        return events
    }

    private fun ResultSet.toStreamRecord(): StreamRecord =
        StreamRecord(
            id = AggregateId(getUuid("stream_id")),
            type = NamedAggregateType(getString("type")),
            version = getLong("version"),
            createdAt = getKotlinInstant("created_at"),
            updatedAt = getKotlinInstant("updated_at"),
        )
}

private data class NamedAggregateType(
    private val value: String,
) : AggregateType {
    override fun name(): String = value
}

private fun List<EncodedEvent>.sharedContext() =
    also { events ->
        val contextId = events.first().contextId
        require(events.all { it.contextId == contextId }) {
            "all events in one append must share the same contextId"
        }
        requireUuid(contextId.value, "contextId")
    }.first().contextId

private fun requireUuid(value: String, label: String): String {
    try {
        UUID.fromString(value)
    } catch (error: IllegalArgumentException) {
        throw IllegalArgumentException("$label must be a uuid, got '$value'", error)
    }
    return value
}

private fun Instant.toJavaInstant(): java.time.Instant =
    java.time.Instant.ofEpochSecond(epochSeconds, nanosecondsOfSecond.toLong())
