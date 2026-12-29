package io.eventmint.cqrs.projection.engine

/**
 * Catch-up and live loop for one log.
 *
 * A [io.eventmint.cqrs.projection.ProjectionDriver] supplies the source, checkpoint store, and notifier.
 * This engine is what runs them.
 *
 * One engine instance is one active run. Do not call [replay], [rebuild], or [liveSync] concurrently
 * on the same instance. The default implementation is [DefaultProjectionEngine], which supports event logs
 * and one live runner per `(projectorId, contextId, shard)`. The default shard is `1`.
 *
 * [replay] and [rebuild] are bounded catch-up. The caller starts [liveSync] separately when the
 * process should keep following the log.
 */
interface ProjectionEngine {
    /**
     * Resumes from the stored checkpoint and catches up to the tail snapshotted at the start.
     */
    suspend fun replay()

    /**
     * Rewinds the checkpoint to the start of the log and re-reads history.
     */
    suspend fun rebuild()

    /** Live loop from the stored checkpoint. A missing checkpoint row is created before the loop starts. */
    suspend fun liveSync()
}
