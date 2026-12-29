package io.eventmint.eventlog.postgres

import io.eventmint.core.context.ContextId
import java.time.Instant

/**
 * Outcome of one [PostgresStreamCreator.create] or [PostgresEventAppender.append].
 *
 * @param positions Positions assigned to the events, in the order they were given.
 * @param streamVersion Stream version after the write: the previous version (0 for a new stream) plus the number of events.
 */
data class PostgresAppendResult(
    val positions: List<Long>,
    val streamVersion: Long,
) {
    /** Position of the last event in this write. */
    val lastPosition: Long
        get() = positions.last()
}

/**
 * One event row to insert. The creator or appender assigns its position.
 *
 * @param eventId Unique event id. The `events` primary key. Stored as `uuid`.
 * @param type Event type name stored for selector filtering.
 * @param occurredAt Time stored in `occurred_at` as UTC.
 * @param payload Event body as JSON text. Stored in `events.payload` as `jsonb`.
 * @param createdBy Who created this event: a user, service, or other id. Stored in `events.created_by` as `uuid`. Null when unknown.
 * @param metadata Event metadata as JSON text. Default is `{}`.
 */
class PostgresNewEvent(
    val eventId: String,
    val type: String,
    val occurredAt: Instant,
    val payload: String,
    val createdBy: String? = null,
    val metadata: String = "{}",
)

/**
 * [PostgresStreamCreator.create] found a stream with this id already. Retrying the same create fails the same way.
 *
 * @param contextId Context of the create request.
 * @param streamId Stream id already in use.
 * @param streamType Type passed to the create.
 */
class PostgresStreamAlreadyExists(
    val contextId: ContextId,
    val streamId: String,
    val streamType: String,
) : IllegalStateException(
        "stream ${contextId.value}/$streamType/$streamId already exists",
    )

/**
 * [PostgresEventAppender.append] found no stream with this id. Usually a wrong id, or a stream never created.
 * Retrying the same append fails the same way.
 *
 * @param contextId Context of the append request.
 * @param streamId Stream that was not found.
 * @param streamType Type passed to the append.
 */
class PostgresStreamNotFound(
    val contextId: ContextId,
    val streamId: String,
    val streamType: String,
) : IllegalStateException(
        "stream ${contextId.value}/$streamType/$streamId does not exist",
    )

/**
 * The stream exists, but another writer moved it past the version the caller expected.
 * Reload the stream, decide again, and retry with the new version.
 *
 * @param contextId Context of the stream that lost the compare.
 * @param streamId Stream that lost the compare.
 * @param streamType Type of that stream.
 * @param expectedVersion Version passed by the caller.
 * @param actualVersion Version stored when the append was rejected.
 */
class PostgresStreamConflict(
    val contextId: ContextId,
    val streamId: String,
    val streamType: String,
    val expectedVersion: Long,
    val actualVersion: Long,
) : IllegalStateException(
        "stream ${contextId.value}/$streamType/$streamId is out of date: " +
            "version is $actualVersion, expected $expectedVersion",
    )
