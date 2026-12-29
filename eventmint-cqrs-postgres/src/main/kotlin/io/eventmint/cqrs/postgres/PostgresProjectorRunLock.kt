package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.engine.ProjectionRunGuard
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.sql.Connection
import javax.sql.DataSource
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Session advisory lock for one `(projectorId, contextId, shard)` runner.
 *
 * [hold] checks out a dedicated connection, takes `pg_try_advisory_lock`, runs the projection, then unlocks.
 * The connection stays checked out for the whole run. A second runner for the same key fails.
 * If that connection dies, Postgres releases the lock and the run stops.
 *
 * The default deploy is one process per `(projectorId, contextId, shard)`. The default shard is
 * [ProjectorShard.ONE]. The supported Postgres deploy today is one live instance per projector and context.
 * That instance reads the full context log. If that process crashes, restart it; the next run resumes
 * from the saved checkpoint. Distinct shards keep separate checkpoint rows and locks.
 *
 * The lock uses one pool connection for the whole run. Size the pool for one extra connection per
 * concurrent `(projectorId, contextId, shard)` runner, plus the connections needed by the rest of the application.
 *
 * The lock namespace is distinct from the event-log append lock.
 */
class PostgresProjectorRunLock(
    private val dataSource: DataSource,
    private val projectorId: ProjectorId,
    private val contextId: ContextId,
    private val shard: ProjectorShard = ProjectorShard.ONE,
    private val checkInterval: Duration = 1.seconds,
) : ProjectionRunGuard {
    override suspend fun hold(onLost: () -> Unit, block: suspend () -> Unit) {
        val held = acquire()
        try {
            coroutineScope {
                val watch = launch {
                    while (isActive) {
                        delay(checkInterval)
                        if (!held.isHeld()) {
                            onLost()
                            break
                        }
                    }
                }
                try {
                    block()
                    if (!held.isHeld()) {
                        onLost()
                        throw PostgresProjectorOwnershipLostException(projectorId, contextId, shard)
                    }
                } finally {
                    watch.cancel()
                }
            }
        } finally {
            held.close()
        }
    }

    private suspend fun acquire(): HeldLock =
        withContext(Dispatchers.IO) {
            val connection = dataSource.connection
            try {
                val locked = connection.prepareStatement(TRY_LOCK).use { statement ->
                    statement.setString(1, lockKey())
                    statement.setLong(2, LOCK_NAMESPACE)
                    statement.executeQuery().use { rows ->
                        rows.next() && rows.getBoolean(1)
                    }
                }
                if (!locked) {
                    connection.close()
                    throw PostgresProjectorAlreadyRunningException(projectorId, contextId, shard)
                }
                HeldLock(connection, lockKey())
            } catch (error: Throwable) {
                if (!connection.isClosed) {
                    connection.close()
                }
                throw error
            }
        }

    private fun unlockQuietly(connection: Connection, lockKey: String) {
        try {
            if (!connection.isClosed) {
                connection.prepareStatement(UNLOCK).use { statement ->
                    statement.setString(1, lockKey)
                    statement.setLong(2, LOCK_NAMESPACE)
                    statement.executeQuery().use { rows -> rows.next() }
                }
            }
        } catch (_: Exception) {
            // The session is gone; Postgres already released the advisory lock.
        }
    }

    private fun lockKey(): String = "${projectorId.value}:${contextId.value}:${shard.value}"

    private inner class HeldLock(
        private val connection: Connection,
        private val lockKey: String,
    ) {
        suspend fun isHeld(): Boolean =
            withContext(Dispatchers.IO) {
                try {
                    !connection.isClosed && connection.isValid(2)
                } catch (_: Exception) {
                    false
                }
            }

        suspend fun close() {
            withContext(Dispatchers.IO) {
                try {
                    unlockQuietly(connection, lockKey)
                } finally {
                    connection.close()
                }
            }
        }
    }

    companion object {
        /** Seed for the projector-run lock hash. Distinct from the event-log append lock namespace. */
        const val LOCK_NAMESPACE: Long = 0x45465052

        private const val TRY_LOCK: String =
            "SELECT pg_try_advisory_lock(hashtextextended(?::text, ?))"

        private const val UNLOCK: String =
            "SELECT pg_advisory_unlock(hashtextextended(?::text, ?))"
    }
}

/** Thrown when another runner already holds the session lock for this projector, context, and shard. */
class PostgresProjectorAlreadyRunningException(
    projectorId: ProjectorId,
    contextId: ContextId,
    shard: ProjectorShard = ProjectorShard.ONE,
) : RuntimeException(
        "Projector ${projectorId.value} is already running for context ${contextId.value} shard ${shard.value}",
    )

/** Thrown when the session lock connection dies while the projector is still running. */
class PostgresProjectorOwnershipLostException(
    projectorId: ProjectorId,
    contextId: ContextId,
    shard: ProjectorShard = ProjectorShard.ONE,
) : RuntimeException(
        "Projector ${projectorId.value} lost run ownership for context ${contextId.value} shard ${shard.value}",
    )
