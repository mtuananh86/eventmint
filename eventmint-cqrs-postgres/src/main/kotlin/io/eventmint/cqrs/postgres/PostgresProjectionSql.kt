package io.eventmint.cqrs.postgres

/**
 * SQL for projection reads and `projector_checkpoints`.
 * Placeholders are JDBC `?` parameters in the order each caller binds them.
 */
internal object PostgresProjectionSql {
    /**
     * Highest `position` in `events`.
     *
     * @param perContext When true, the statement takes one `context_id` parameter. When false, it scans the whole table.
     */
    fun maxPosition(perContext: Boolean): String =
        if (perContext) {
            "SELECT COALESCE(MAX(position), 0) FROM events WHERE context_id = ?"
        } else {
            "SELECT COALESCE(MAX(position), 0) FROM events"
        }

    /**
     * One ascending page of `events` with `position` strictly after the first parameter and at most the second.
     *
     * @param perContext When true, the third parameter is `context_id` and the fourth is `LIMIT`. When false, the third parameter is `LIMIT`.
     */
    fun page(perContext: Boolean): String =
        if (perContext) {
            """
            SELECT event_id, context_id, type, position, occurred_at,
                   payload, metadata, stream_id, stream_type, created_by
            FROM events
            WHERE position > ? AND position <= ? AND context_id = ?
            ORDER BY position
            LIMIT ?
            """.trimIndent()
        } else {
            """
            SELECT event_id, context_id, type, position, occurred_at,
                   payload, metadata, stream_id, stream_type, created_by
            FROM events
            WHERE position > ? AND position <= ?
            ORDER BY position
            LIMIT ?
            """.trimIndent()
        }

    /** Loads one checkpoint. Parameters: `projector_id`, `context_id`, `shard`. */
    const val LOAD_CHECKPOINT: String = """
        SELECT last_processed_position, max_processed_position
        FROM projector_checkpoints
        WHERE projector_id = ? AND context_id = ? AND shard = ?
    """

    /**
     * Inserts or replaces one checkpoint.
     * Parameters: `projector_id`, `context_id`, `shard`, `name`, `last_processed_position`, `max_processed_position`.
     */
    const val SAVE_CHECKPOINT: String = """
        INSERT INTO projector_checkpoints(
          projector_id, context_id, shard, name, last_processed_position, max_processed_position, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, current_timestamp)
        ON CONFLICT (projector_id, context_id, shard) DO UPDATE
        SET name = excluded.name,
            last_processed_position = excluded.last_processed_position,
            max_processed_position = excluded.max_processed_position,
            updated_at = current_timestamp
    """

    /** Deletes one checkpoint. Parameters: `projector_id`, `context_id`, `shard`. */
    const val CLEAR_CHECKPOINT: String = """
        DELETE FROM projector_checkpoints
        WHERE projector_id = ? AND context_id = ? AND shard = ?
    """
}
