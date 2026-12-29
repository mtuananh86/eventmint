package io.eventmint.cqrs.projection.checkpoint

/**
 * What a projector saves so it can resume one log.
 *
 * Cursors are `Long` log positions. A state decides where reading resumes, which deliveries
 * count as replay, and how progress moves. Implementations are immutable. Every transition
 * returns a new state.
 *
 * @param S The implementing type, so transitions return it without casts.
 */
interface CheckpointState<S : CheckpointState<S>> {
    /** The next read returns positions strictly after this one. */
    val resumeAfter: Long

    /** True when [cursor] was covered by an earlier run, so its delivery is labelled replay. */
    fun isReplay(cursor: Long): Boolean

    /** State after everything up to [cursor] has been projected or skipped. */
    fun advanceTo(cursor: Long): S

    /** State whose next read restarts after [start]. Used by rebuild. Replay labelling may be kept. */
    fun rewindTo(start: Long): S

    /** State that keeps the furthest progress of this and [other]. */
    fun mergeWith(other: S): S
}

/** Builds the state for a projector with no stored checkpoint. */
fun interface CheckpointStateFactory<S : CheckpointState<S>> {
    /**
     * @param start Position before the first event. Eventmint event logs start at `0`.
     * @param tail End of the log when the state is created.
     */
    fun create(start: Long, tail: Long): S
}
