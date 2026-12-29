package io.eventmint.eventlog.postgres

import kotlinx.datetime.Instant

/**
 * One row from `events`. [payload] and [metadata] are JSON text.
 *
 * @param eventId Unique id of this event.
 * @param contextId Context that owns the position sequence when the log is per-context. Stored as `uuid`.
 * @param type Event type name stored on the row.
 * @param position Ordering position in the log.
 * @param occurredAt When the event happened.
 * @param payload Event body as JSON text.
 * @param metadata Event metadata as JSON text. `{}` when the column is null.
 * @param streamId Aggregate id this event belongs to.
 * @param streamType Aggregate type stored on `streams.type` and copied onto this row.
 * @param createdBy Who created this event. Stored as `uuid`. Null when the writer did not record a creator.
 */
class PostgresEventRow(
    val eventId: String,
    val contextId: String,
    val type: String,
    val position: Long,
    val occurredAt: Instant,
    val payload: String,
    val metadata: String,
    val streamId: String,
    val streamType: String,
    val createdBy: String?,
)
