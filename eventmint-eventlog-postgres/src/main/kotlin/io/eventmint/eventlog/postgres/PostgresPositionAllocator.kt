package io.eventmint.eventlog.postgres

import java.sql.Connection
import java.util.UUID

/**
 * Hands out the next `events.position` for one log.
 *
 * [PostgresStreamCreator] and [PostgresEventAppender] call [nextBatch] inside the write transaction, after the advisory lock
 * for that log. The lock lasts until commit, so positions become visible in the order they were allocated.
 * Readers that page by `position > cursor` therefore never pass a position that commits later.
 *
 * An allocator only has to return increasing values per log. Gaps are allowed.
 * Custom allocators can implement only [next]; [nextBatch] then calls [next] once per event.
 */
fun interface PostgresPositionAllocator {
    /**
     * @param connection Connection of the append transaction. The log lock is already held.
     * @param logKey Key of the log, matching `event_log_counters.log_key` (`uuid`): the context id for a per-context log, or [PostgresEventAppender.GLOBAL_LOG_KEY] for the global log.
     * @return Position for the event being appended.
     */
    fun next(connection: Connection, logKey: UUID): Long

    /**
     * Allocates [count] positions for one append. The default implementation calls [next] once per event.
     *
     * @param count Number of events in this append. Must be greater than 0.
     * @return Positions in append order.
     */
    fun nextBatch(connection: Connection, logKey: UUID, count: Int): List<Long> {
        require(count > 0) { "count must be greater than 0" }
        return List(count) { next(connection, logKey) }
    }
}

/**
 * Takes positions from a Postgres sequence with `nextval`.
 *
 * One sequence serves every log. Per-context positions are then increasing but not contiguous.
 * A rolled back append leaves a gap, because `nextval` is not transactional.
 *
 * @param sequenceName Sequence to read. [PostgresEventLogSchema.MIGRATION_SCRIPT] creates [DEFAULT_SEQUENCE].
 */
class PostgresSequenceAllocator(
    private val sequenceName: String = DEFAULT_SEQUENCE,
) : PostgresPositionAllocator {
    override fun next(connection: Connection, logKey: UUID): Long =
        connection.prepareStatement(PostgresEventSql.NEXT_SEQUENCE_VALUE).use { statement ->
            statement.setString(1, sequenceName)
            statement.executeQuery().use { rows ->
                check(rows.next()) { "nextval returned no row for $sequenceName" }
                rows.getLong(1)
            }
        }

    override fun nextBatch(connection: Connection, logKey: UUID, count: Int): List<Long> {
        require(count > 0) { "count must be greater than 0" }
        return connection.prepareStatement(PostgresEventSql.NEXT_SEQUENCE_VALUES).use { statement ->
            statement.setString(1, sequenceName)
            statement.setInt(2, count)
            statement.executeQuery().use { rows ->
                buildList {
                    while (rows.next()) add(rows.getLong(1))
                }.also { positions ->
                    check(positions.size == count) {
                        "nextval returned ${positions.size} positions for $sequenceName, expected $count"
                    }
                }
            }
        }
    }

    companion object {
        const val DEFAULT_SEQUENCE: String = "events_position_seq"
    }
}

/**
 * Takes positions from one `event_log_counters` row per log.
 *
 * Positions are contiguous per log and start at 1. A rolled back append also rolls back its increment, so there are no gaps.
 * The row update locks the counter until commit, which serializes writers to the same log.
 */
object PostgresCounterTableAllocator : PostgresPositionAllocator {
    override fun next(connection: Connection, logKey: UUID): Long =
        connection.prepareStatement(PostgresEventSql.NEXT_COUNTER_VALUE).use { statement ->
            statement.setUuid(1, logKey)
            statement.executeQuery().use { rows ->
                check(rows.next()) { "event_log_counters returned no row for $logKey" }
                rows.getLong(1)
            }
        }

    override fun nextBatch(connection: Connection, logKey: UUID, count: Int): List<Long> {
        require(count > 0) { "count must be greater than 0" }
        val last = connection.prepareStatement(PostgresEventSql.NEXT_COUNTER_VALUES).use { statement ->
            statement.setUuid(1, logKey)
            statement.setLong(2, count.toLong())
            statement.setLong(3, count.toLong())
            statement.executeQuery().use { rows ->
                check(rows.next()) { "event_log_counters returned no row for $logKey" }
                rows.getLong(1)
            }
        }
        return ((last - count + 1)..last).toList()
    }
}
