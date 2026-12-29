package io.eventmint.eventlog.postgres

/**
 * DDL for the Postgres event log: `streams`, append-only `events`, `audits`, and `projector_checkpoints`.
 *
 * `streams.stream_id` is the aggregate id and the only primary key. `context_id` is a required `uuid`, the same type as the other id columns. It is not part of the key. `type` is required and must not be blank.
 * `version` is the only optimistic lock.
 * `events.context_id` is stored on each event so a reader can scan one context without joining `streams`.
 * `events` does not store a payload format. The caller decodes `payload` with the format configured in code.
 * `events.position` is the log cursor. Apply every script in [MIGRATION_SCRIPTS], or [DDL], once.
 *
 * The `events` primary key is `event_id`.
 * Global topology requires `position` to be unique across `events`.
 * Per-context topology keeps positions unique with `(context_id, position)`. That unique index is not the primary key.
 * `events_position_idx` serves global tail and page reads. It is not unique, because per-context counters repeat positions across contexts.
 *
 * [PostgresEventAppender] assigns `position`. `events.created_by` records who created the event and may be null. `events_position_seq` backs [PostgresSequenceAllocator].
 * `audits` stores facts that do not change aggregate state. Audit rows have no position and are not projected.
 * `event_log_counters` backs [PostgresCounterTableAllocator] with one row per log key.
 * `projector_checkpoints` is created here so one schema script serves both CQRS projectors and ES stores. The event-log writers do not read or write that table.
 * One runner owns each `(projector_id, context_id, shard)` checkpoint. The default shard is `1`.
 * Event type, stream type, shard, and projector name are `varchar`.
 * The default deploy is one process for that key.
 *
 * Schema SQL lives on the classpath under [MIGRATION_LOCATION]. File names follow the Flyway
 * versioned convention `V<version>__<description>.sql`. [LIQUIBASE_CHANGELOG] includes those same
 * scripts. Run the EventMint scripts before any application migration.
 */
object PostgresEventLogSchema {
    /** Classpath directory of the versioned SQL scripts. */
    const val MIGRATION_LOCATION: String = "db/eventmint/migration"

    /** Liquibase changelog that includes every script in [MIGRATION_SCRIPTS]. */
    const val LIQUIBASE_CHANGELOG: String = "db/eventmint/changelog/db.changelog-eventmint.xml"

    /**
     * First schema script. Apply this before any application database script.
     * New databases also need every later file in [MIGRATION_SCRIPTS].
     */
    const val MIGRATION_SCRIPT: String = "V1__eventmint_create_event_log.sql"

    /** Versioned scripts in apply order. */
    val MIGRATION_SCRIPTS: List<String> = listOf(MIGRATION_SCRIPT)

    /**
     * DDL from every script in [MIGRATION_SCRIPTS], for tests and for applying the schema without Flyway or Liquibase.
     */
    val DDL: String = MIGRATION_SCRIPTS.joinToString(separator = "\n") { loadScript(it) }

    private fun loadScript(fileName: String): String {
        val path = "$MIGRATION_LOCATION/$fileName"
        val stream = PostgresEventLogSchema::class.java.classLoader.getResourceAsStream(path)
            ?: error("Missing EventMint migration script on the classpath: $path")
        return stream.bufferedReader(Charsets.UTF_8).use { it.readText() }.trimEnd() + "\n"
    }
}

/**
 * Compatibility alias for [PostgresEventLogSchema].
 *
 * The schema used to live in `eventmint-cqrs-postgres` under this name.
 */
@Deprecated(
    message = "Renamed to PostgresEventLogSchema",
    replaceWith = ReplaceWith("PostgresEventLogSchema"),
)
typealias PostgresProjectionSchema = PostgresEventLogSchema
