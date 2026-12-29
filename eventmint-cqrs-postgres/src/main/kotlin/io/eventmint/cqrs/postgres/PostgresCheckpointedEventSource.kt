package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.ProjectorDeployment
import io.eventmint.cqrs.projection.ProjectorShards
import io.eventmint.cqrs.projection.matches
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.EventStream
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.eventlog.postgres.PostgresEventRow
import io.eventmint.eventlog.postgres.setUuid
import io.eventmint.eventlog.postgres.toPostgresEventRow
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.sql.Connection
import javax.sql.DataSource

/**
 * Reads `events` as a long-position log. Stream metadata lives in `streams`.
 *
 * [contextId] set means per-context positions. Null means one global position sequence.
 * [decode] turns a row into the domain [Event] the projector receives.
 * The runner sets the replay flag; rows are delivered with `replay = false`.
 * When [ProjectorDeployment.shardCount] is 1, every stream is delivered. The default deployment is shard `1`.
 * The supported Postgres deploy today uses that default: one live instance per projector and context
 * reads the full context log.
 * When [ProjectorDeployment.shardCount] is greater than 1, the source still pages the shared log.
 * A row is delivered when [ProjectorShards.shardOf] maps its `stream_id` to [ProjectorDeployment.shard].
 * The tail stays the log tail, so a shard checkpoint can gap-skip positions owned by other shards.
 *
 * @param dataSource Connections for tail and page queries. [lastCursor] opens and closes its own connection.
 * One [replay] stream reuses a single connection until the stream is closed.
 * @param contextId When set, positions are per context and queries filter `context_id`. Null reads one global sequence.
 * @param id Name of this feed. Per-context registries use the context id. The global registry uses `global`.
 * @param decode Maps one `events` row to the domain event on the delivery.
 * @param deployment Runner shard and shard count for this source. Default is [ProjectorDeployment.SINGLE].
 */
class PostgresCheckpointedEventSource(
    private val dataSource: DataSource,
    private val contextId: ContextId?,
    override val id: EventSourceId,
    private val decode: (PostgresEventRow) -> Event,
    private val deployment: ProjectorDeployment = ProjectorDeployment.SINGLE,
) : CheckpointedEventSource {
    init {
        ProjectorShards.requirePostgresAssignment(deployment)
    }

    private val perContext: Boolean = contextId != null

    /**
     * Cursor before the first event: [0L], which is 0.
     *
     * @param definition Accepted by the source contract. This log does not vary the start by projector.
     */
    override suspend fun firstCursor(definition: ProjectorDefinition): Long = 0L

    /**
     * Highest `position` in `events` for this source. `0` when the table has no matching rows.
     *
     * @param definition Accepted by the source contract. The tail is the log tail, not a per-projector cursor.
     */
    override suspend fun lastCursor(definition: ProjectorDefinition): Long =
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(PostgresProjectionSql.maxPosition(perContext))
                    .use { statement ->
                        if (perContext) statement.setUuid(1, contextId!!.value)
                        statement.executeQuery().use { rows ->
                            rows.next()
                            rows.getLong(1)
                        }
                    }
            }
        }

    /**
     * Pages `events` with `position` strictly after [from] and at most [to].
     *
     * @param definition Supplies [ProjectorDefinition.batchSize] and [ProjectorDefinition.eventSelector].
     *   Shard filtering uses this source's [ProjectorDeployment].
     * @param from Exclusive start. The engine passes the last processed cursor.
     * @param to Inclusive end. The driver passes the frozen tail.
     * @param metadata Accepted by the source contract. This adapter does not read it.
     */
    override suspend fun replay(
        definition: ProjectorDefinition,
        from: Long,
        to: Long,
        metadata: EventMetadata,
    ): EventStream = PagingStream(from, to, definition)

    /**
     * One page range from [cursor] to the current tail. A null [cursor] starts at [firstCursor].
     *
     * @param definition Projector whose selector and batch size the page uses.
     * @param cursor Last processed cursor. Null means nothing has been processed for this call.
     * @param metadata Forwarded to [replay]. This adapter does not read it.
     */
    override suspend fun sync(
        definition: ProjectorDefinition,
        cursor: Long?,
        metadata: EventMetadata,
    ): EventStream =
        replay(
            definition,
            from = cursor ?: firstCursor(definition),
            to = lastCursor(definition),
            metadata = metadata,
        )

    /**
     * One keyset page of raw rows. The caller advances `after` to the last row, including rows the selector drops.
     *
     * @param after Exclusive lower bound (`position > after`).
     * @param until Inclusive upper bound (`position <= until`).
     * @param limit Maximum raw rows in this page. Comes from [ProjectorDefinition.batchSize].
     *   Filtered-out rows still count toward the limit; the cursor advances past them.
     * @return Rows in ascending `position`. Empty when nothing remains in the range.
     */
    private fun fetch(connection: Connection, after: Long, until: Long, limit: Int): List<PostgresEventRow> =
        connection.prepareStatement(PostgresProjectionSql.page(perContext))
            .use { statement ->
                statement.setLong(1, after)
                statement.setLong(2, until)
                if (perContext) {
                    statement.setUuid(3, contextId!!.value)
                    statement.setInt(4, limit)
                } else {
                    statement.setInt(3, limit)
                }
                statement.executeQuery().use { rows ->
                    val page = mutableListOf<PostgresEventRow>()
                    while (rows.next()) page += rows.toPostgresEventRow()
                    page
                }
            }

    /**
     * Walks `(after, until]` until a page contains a selected event or the range is exhausted.
     *
     * @param after Exclusive start. Updated to the last raw row of each page so filtered pages still move forward.
     * @param until Inclusive end captured when the stream was opened.
     * @param definition Selector and batch size for each page.
     */
    private inner class PagingStream(
        private var after: Long,
        private val until: Long,
        private val definition: ProjectorDefinition,
    ) : EventStream {
        private var connection: Connection? = null

        /**
         * Next non-empty selected page.
         *
         * @return The page, or null when no selected event remains at or before [until].
         */
        override suspend fun receive(): List<ProjectedEvent>? {
            while (true) {
                val rows = withContext(Dispatchers.IO) {
                    fetch(replayConnection(), after, until, definition.batchSize)
                }
                if (rows.isEmpty()) return null
                after = rows.last().position
                val deliveries = rows.mapNotNull { row ->
                    if (!definition.eventSelector.matches(row.type)) return@mapNotNull null
                    if (!ProjectorShards.accepts(row.streamId, deployment)) return@mapNotNull null
                    ProjectedEvent(
                        event = decode(row),
                        contextId = ContextId(row.contextId),
                        position = row.position,
                        replay = false,
                    )
                }

                if (deliveries.isNotEmpty()) {
                    return deliveries
                }
            }
        }

        override fun close() {
            connection?.close()
            connection = null
        }

        private fun replayConnection(): Connection =
            connection ?: dataSource.connection.also { connection = it }
    }
}
