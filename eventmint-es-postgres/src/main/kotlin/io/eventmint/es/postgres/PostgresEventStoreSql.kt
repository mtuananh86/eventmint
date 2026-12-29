package io.eventmint.es.postgres

/**
 * SQL for [PostgresEventStore] stream reads.
 * Placeholders are JDBC `?` parameters in the order each caller binds them.
 */
internal object PostgresEventStoreSql {
    /** One stream metadata row. Parameters: `stream_id`, `type`. */
    const val LOAD_STREAM: String = """
        SELECT stream_id, type, version, created_at, updated_at
        FROM streams
        WHERE stream_id = ? AND type = ?
    """

    /**
     * Shared select list for stream event reads.
     * Callers add `WHERE` and `ORDER BY position`.
     */
    const val EVENT_COLUMNS: String = """
        event_id, context_id, type, position, occurred_at,
        payload, metadata, stream_id, stream_type, created_by
    """

    /** All events for one stream. Parameters: `stream_id`, `stream_type`. */
    val LOAD_EVENTS: String = """
        SELECT $EVENT_COLUMNS
        FROM events
        WHERE stream_id = ? AND stream_type = ?
        ORDER BY position
    """

    /**
     * First page of stream events. Parameters: `stream_id`, `stream_type`, `limit`.
     * Callers bind `limit + 1` so [io.eventmint.core.page.pageFromLookahead] can detect a later row.
     */
    val LOAD_EVENTS_PAGE: String = """
        SELECT $EVENT_COLUMNS
        FROM events
        WHERE stream_id = ? AND stream_type = ?
        ORDER BY position
        LIMIT ?
    """

    /**
     * Stream event page after a position.
     * Parameters: `stream_id`, `stream_type`, exclusive `position`, `limit`.
     * Callers bind `limit + 1` so [io.eventmint.core.page.pageFromLookahead] can detect a later row.
     */
    val LOAD_EVENTS_PAGE_AFTER: String = """
        SELECT $EVENT_COLUMNS
        FROM events
        WHERE stream_id = ? AND stream_type = ? AND position > ?
        ORDER BY position
        LIMIT ?
    """

    /** One event in a stream. Parameters: `stream_id`, `stream_type`, `event_id`. */
    val LOAD_STREAM_EVENT: String = """
        SELECT $EVENT_COLUMNS
        FROM events
        WHERE stream_id = ? AND stream_type = ? AND event_id = ?
    """

    /** Stream events after a position. Parameters: `stream_id`, `stream_type`, exclusive `position`. */
    val LOAD_EVENTS_AFTER_POSITION: String = """
        SELECT $EVENT_COLUMNS
        FROM events
        WHERE stream_id = ? AND stream_type = ? AND position > ?
        ORDER BY position
    """
}
