package io.eventmint.cqrs.projection.checkpoint

/**
 * Checkpoint state for event-log projection: the last applied position plus a watermark for replay labelling.
 *
 * Reading resumes after [lastProcessedPosition]. A delivery at or under [maxProcessedPosition] is replay.
 * Rebuild rewinds [lastProcessedPosition] and keeps [maxProcessedPosition].
 *
 * @param lastProcessedPosition Position already applied. The next drain reads strictly after it.
 * @param maxProcessedPosition Highest position ever applied. A new row seeds it with the log tail.
 */
data class EventLogCheckpointState(
    val lastProcessedPosition: Long,
    val maxProcessedPosition: Long,
) : CheckpointState<EventLogCheckpointState> {
    override val resumeAfter: Long
        get() = lastProcessedPosition

    override fun isReplay(cursor: Long): Boolean = cursor <= maxProcessedPosition

    override fun advanceTo(cursor: Long): EventLogCheckpointState =
        EventLogCheckpointState(
            lastProcessedPosition = cursor,
            maxProcessedPosition = maxOf(maxProcessedPosition, cursor),
        )

    override fun rewindTo(start: Long): EventLogCheckpointState = copy(lastProcessedPosition = start)

    override fun mergeWith(other: EventLogCheckpointState): EventLogCheckpointState =
        EventLogCheckpointState(
            lastProcessedPosition = maxOf(lastProcessedPosition, other.lastProcessedPosition),
            maxProcessedPosition = maxOf(maxProcessedPosition, other.maxProcessedPosition),
        )

    companion object {
        /** New rows start at `start` with the watermark at the tail, so the existing backlog is labelled replay. */
        fun factory(): CheckpointStateFactory<EventLogCheckpointState> =
            CheckpointStateFactory { start, tail ->
                EventLogCheckpointState(lastProcessedPosition = start, maxProcessedPosition = tail)
            }
    }
}
