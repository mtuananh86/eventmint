package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.setUuid
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import javax.sql.DataSource

/**
 * `projector_checkpoints` store for [EventLogCheckpointState] over `bigint` cursors.
 *
 * [save] writes both cursors as given. One runner per `(projectorId, contextId, shard)` owns that row.
 * The default shard is [ProjectorShard.ONE].
 */
class PostgresProjectorCheckpointStore(
    private val dataSource: DataSource,
) : ProjectorCheckpointStore<EventLogCheckpointState> {
    /**
     * @param projectorId Projector half of the checkpoint key.
     * @param contextId Context of the checkpoint key. One binding has one row per shard.
     * @param shard Shard of the checkpoint key. Defaults to [ProjectorShard.ONE].
     * @return The stored state, or null when this projector has never run for [contextId] and [shard].
     */
    override suspend fun load(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard,
    ): EventLogCheckpointState? =
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(PostgresProjectionSql.LOAD_CHECKPOINT).use { statement ->
                    statement.setUuid(1, projectorId.value)
                    statement.setUuid(2, contextId.value)
                    statement.setString(3, shard.value)
                    statement.executeQuery().use { rows ->
                        if (!rows.next()) return@withContext null
                        EventLogCheckpointState(
                            lastProcessedPosition = rows.getLong("last_processed_position"),
                            maxProcessedPosition = rows.getLong("max_processed_position"),
                        )
                    }
                }
            }
        }

    /**
     * Inserts or replaces the checkpoint row.
     *
     * @param projectorId Projector half of the checkpoint key. Stored as `uuid`.
     * @param contextId Context half of the checkpoint key. Stored as `uuid`.
     * @param checkpoint Cursors to store. Both fields are written as given.
     * @param name Projector label stored in `name`.
     * @param shard Shard of the checkpoint key. Stored as `varchar`.
     */
    override suspend fun save(
        projectorId: ProjectorId,
        contextId: ContextId,
        checkpoint: EventLogCheckpointState,
        name: String,
        shard: ProjectorShard,
    ) {
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(PostgresProjectionSql.SAVE_CHECKPOINT).use { statement ->
                    statement.setUuid(1, projectorId.value)
                    statement.setUuid(2, contextId.value)
                    statement.setString(3, shard.value)
                    statement.setString(4, name)
                    statement.setLong(5, checkpoint.lastProcessedPosition)
                    statement.setLong(6, checkpoint.maxProcessedPosition)
                    statement.executeUpdate()
                }
            }
        }
    }

    /**
     * Deletes the checkpoint row. The next run seeds a new one.
     *
     * @param projectorId Projector half of the checkpoint key.
     * @param contextId Context half of the checkpoint key.
     * @param shard Shard of the checkpoint key.
     */
    override suspend fun clear(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard,
    ) {
        withContext(Dispatchers.IO) {
            dataSource.connection.use { connection ->
                connection.prepareStatement(PostgresProjectionSql.CLEAR_CHECKPOINT).use { statement ->
                    statement.setUuid(1, projectorId.value)
                    statement.setUuid(2, contextId.value)
                    statement.setString(3, shard.value)
                    statement.executeUpdate()
                }
            }
        }
    }
}
