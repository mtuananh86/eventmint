package io.eventmint.cqrs.projection

/**
 * A [Projector] that can start catch-up and live sync.
 * [project] still only handles a batch. The run methods start the engine.
 *
 * [replay] and [rebuild] catch up and return. Call [liveSync] afterwards when the process
 * should keep following the log.
 */
interface RunnableProjector : Projector {
    /** Resumes from the stored checkpoint and catches up to the current tail. */
    suspend fun replay()

    /** Rewinds to the start of the log and re-reads history. */
    suspend fun rebuild()

    /** Live loop from the stored checkpoint. */
    suspend fun liveSync()
}
