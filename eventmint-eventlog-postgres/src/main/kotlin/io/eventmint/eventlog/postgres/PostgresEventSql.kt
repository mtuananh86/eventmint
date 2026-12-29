package io.eventmint.eventlog.postgres

/**
 * SQL for writing `streams` and `events`, and for allocating log positions.
 * Placeholders are JDBC `?` parameters in the order each caller binds them.
 */
internal object PostgresEventSql {
    /**
     * Inserts a new stream at its first version. An existing row is left unchanged and the update count is 0.
     * Parameters: `stream_id`, `context_id`, `type`, version (the event count).
     */
    const val CREATE_STREAM: String = """
        INSERT INTO streams (stream_id, context_id, type, version, created_at, updated_at)
        VALUES (?, ?, ?, ?, current_timestamp, current_timestamp)
        ON CONFLICT (stream_id) DO NOTHING
    """

    /**
     * Adds the event count to the stream version only when it still matches the expected value.
     * No returned row means the stream is missing or another writer moved it first; [STREAM_VERSION] tells which.
     * Parameters: event count, `stream_id`, expected version. Returns `version`.
     */
    const val ADVANCE_STREAM_IF_VERSION: String = """
        UPDATE streams
        SET version = version + ?,
            updated_at = current_timestamp
        WHERE stream_id = ? AND version = ?
        RETURNING version
    """

    /**
     * Adds the event count to the stream version without a version check.
     * Parameters: event count, `stream_id`. Returns `version`.
     */
    const val ADVANCE_STREAM: String = """
        UPDATE streams
        SET version = version + ?,
            updated_at = current_timestamp
        WHERE stream_id = ?
        RETURNING version
    """

    /** Current stream version, read after a failed update. No row means the stream does not exist. Parameter: `stream_id`. Returns `version`. */
    const val STREAM_VERSION: String = """
        SELECT version
        FROM streams
        WHERE stream_id = ?
    """

    /**
     * Inserts one event.
     * Parameters: `event_id`, `context_id`, `type`, `position`, `occurred_at`, `payload`, `metadata`, `stream_id`, `stream_type`, `created_by`.
     */
    const val APPEND_EVENT: String = """
        INSERT INTO events(
          event_id, context_id, type, position, occurred_at,
          payload, metadata, stream_id, stream_type, created_by
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

    /**
     * Transaction-scoped advisory lock for one log. Held until commit or rollback.
     * The key is a 64-bit `hashtextextended` of the log key's text form, seeded with the lock namespace.
     * Parameters: log key (`uuid`), lock namespace (`bigint`).
     */
    const val LOCK_EVENT_LOG: String = "SELECT pg_advisory_xact_lock(hashtextextended(?::text, ?))"

    /** Next value of a sequence. Parameter: sequence name. */
    const val NEXT_SEQUENCE_VALUE: String = "SELECT nextval(?::regclass)"

    /**
     * Next [count] values of a sequence, one row each.
     * Parameters: sequence name, count.
     */
    const val NEXT_SEQUENCE_VALUES: String = "SELECT nextval(?::regclass) FROM generate_series(1, ?)"

    /** Increments one `event_log_counters` row, creating it at 1. Parameter: `log_key`. Returns `last_position`. */
    const val NEXT_COUNTER_VALUE: String = """
        INSERT INTO event_log_counters (log_key, last_position)
        VALUES (?, 1)
        ON CONFLICT (log_key) DO UPDATE
        SET last_position = event_log_counters.last_position + 1
        RETURNING last_position
    """

    /**
     * Advances one `event_log_counters` row by [count], creating it at [count].
     * Parameters: `log_key`, count, count. Returns the new `last_position`.
     */
    const val NEXT_COUNTER_VALUES: String = """
        INSERT INTO event_log_counters (log_key, last_position)
        VALUES (?, ?)
        ON CONFLICT (log_key) DO UPDATE
        SET last_position = event_log_counters.last_position + ?
        RETURNING last_position
    """

    /** `pg_notify`. Parameters: channel name, payload text. */
    const val NOTIFY: String = "SELECT pg_notify(?, ?)"

    /**
     * Event ids from one write, used to resolve a lost commit acknowledgement.
     * Parameter: `uuid[]` of event ids.
     */
    const val LOAD_EVENTS_BY_IDS: String = """
        SELECT event_id, stream_id, position
        FROM events
        WHERE event_id = ANY (?)
    """

    /**
     * Inserts one audit row. Audit rows are not events: they have no position and do not change stream version.
     * Parameters: `audit_id`, `context_id`, `type`, `occurred_at`, `payload`, `metadata`, `stream_id` or null, `created_by` or null.
     */
    const val INSERT_AUDIT: String = """
        INSERT INTO audits(
          audit_id, context_id, type, occurred_at,
          payload, metadata, stream_id, created_by
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """

    /** Loads one audit row by primary key. Parameter: `audit_id`. */
    const val SELECT_AUDIT: String = """
        SELECT audit_id, context_id, type, occurred_at, payload, metadata
        FROM audits
        WHERE audit_id = ?
    """

    /**
     * Starts a paged audit read. Callers append optional filters, then `ORDER BY audit_id LIMIT ?`.
     * Page order is UUID identity, not `occurred_at`.
     */
    const val SELECT_AUDIT_PAGE_PREFIX: String = """
        SELECT audit_id, context_id, type, occurred_at, payload, metadata
        FROM audits
        WHERE 1 = 1
    """
}
