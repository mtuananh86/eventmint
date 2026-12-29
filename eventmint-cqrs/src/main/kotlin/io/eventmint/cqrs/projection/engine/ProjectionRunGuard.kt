package io.eventmint.cqrs.projection.engine

/**
 * Exclusive ownership of one projection run.
 *
 * [hold] acquires ownership, runs [block], then releases ownership.
 * If ownership is lost while [block] is running, the guard calls [onLost] and fails the run.
 * A second runner for the same projector, context, and shard must fail instead of waiting.
 * Detection is cooperative: a batch already inside [io.eventmint.cqrs.projection.Projector.project]
 * may finish, and the engine then refuses to save that batch.
 * The default deploy is one process per `(projectorId, contextId, shard)`. The default shard is `1`.
 * If that process crashes, restart it.
 */
fun interface ProjectionRunGuard {
    /**
     * @param onLost Called when ownership disappears during [block]. The engine uses this to stop processing.
     * @param block The owned run: [DefaultProjectionEngine.replay], [DefaultProjectionEngine.rebuild], or [DefaultProjectionEngine.liveSync].
     */
    suspend fun hold(onLost: () -> Unit, block: suspend () -> Unit)
}

/** Thrown when [DefaultProjectionEngine.replay], [DefaultProjectionEngine.rebuild], or [DefaultProjectionEngine.liveSync] is called while that engine is already running. */
class ProjectionEngineAlreadyRunningException(
    message: String = "Projection engine is already running",
) : RuntimeException(message)

/** Thrown when a run continues after its exclusive ownership has disappeared. */
class ProjectionRunOwnershipLostException(
    message: String = "Projection run ownership was lost",
    cause: Throwable? = null,
) : RuntimeException(message, cause)
