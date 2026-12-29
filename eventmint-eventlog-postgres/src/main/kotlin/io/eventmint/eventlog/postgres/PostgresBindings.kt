package io.eventmint.eventlog.postgres

import io.eventmint.core.event.EMPTY_JSON_OBJECT
import kotlinx.datetime.Instant
import org.postgresql.util.PGobject
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.UUID

/** Binds a string id to a `uuid` column. */
fun PreparedStatement.setUuid(index: Int, value: String) {
    setUuid(index, UUID.fromString(value))
}

/** Binds a [UUID] to a `uuid` parameter. */
fun PreparedStatement.setUuid(index: Int, value: UUID) {
    setObject(index, value)
}

/** Binds a nullable string id to a `uuid` column. Null stores SQL NULL. */
fun PreparedStatement.setUuidOrNull(index: Int, value: String?) {
    if (value == null) {
        setObject(index, null)
    } else {
        setUuid(index, value)
    }
}

/** Reads a `uuid` column as the string form stored on [io.eventmint.core.types.ids.Identifier]. */
fun ResultSet.getUuid(column: String): String =
    getObject(column, UUID::class.java).toString()

/** Reads a nullable `uuid` column. Null when the column is SQL NULL. */
fun ResultSet.getUuidOrNull(column: String): String? =
    getObject(column, UUID::class.java)?.toString()

/** Binds a [java.time.Instant] to a `timestamp` (without time zone) column as UTC wall time, independent of the JVM zone. */
fun PreparedStatement.setUtcTimestamp(index: Int, value: java.time.Instant) {
    setObject(index, LocalDateTime.ofInstant(value, ZoneOffset.UTC))
}

/** Reads a `timestamp` (without time zone) column written by [setUtcTimestamp]. */
fun ResultSet.getUtcTimestamp(column: String): java.time.Instant =
    getObject(column, LocalDateTime::class.java).toInstant(ZoneOffset.UTC)

/** Reads a UTC `timestamp` column as a [kotlinx.datetime.Instant]. */
fun ResultSet.getKotlinInstant(column: String): Instant {
    val occurred = getUtcTimestamp(column)
    return Instant.fromEpochSeconds(occurred.epochSecond, occurred.nano.toLong())
}

/** Binds JSON text to a `jsonb` column. */
fun PreparedStatement.setJsonb(index: Int, json: String) {
    val value = PGobject()
    value.type = "jsonb"
    value.value = json
    setObject(index, value)
}

/** Reads a `jsonb` column as JSON text. Null becomes [EMPTY_JSON_OBJECT]. */
fun ResultSet.getJsonb(column: String): String = getString(column) ?: EMPTY_JSON_OBJECT

/**
 * Maps the current `events` row. `payload` and `metadata` are JSON text from `jsonb`.
 *
 * The column names match [PostgresEventLogSchema].
 */
fun ResultSet.toPostgresEventRow(): PostgresEventRow =
    PostgresEventRow(
        eventId = getUuid("event_id"),
        contextId = getUuid("context_id"),
        type = getString("type"),
        position = getLong("position"),
        occurredAt = getKotlinInstant("occurred_at"),
        payload = getJsonb("payload"),
        metadata = getJsonb("metadata"),
        streamId = getUuid("stream_id"),
        streamType = getString("stream_type"),
        createdBy = getUuidOrNull("created_by"),
    )
