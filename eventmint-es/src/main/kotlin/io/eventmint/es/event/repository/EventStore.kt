package io.eventmint.es.event.repository

import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventRecord
import io.eventmint.core.page.Page
import io.eventmint.core.page.pageFromLookahead
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.domain.StreamRecord
import kotlinx.datetime.Instant

/**
 * Persistence for a **streams** + **events** layout (storage terms): one aggregate metadata row plus
 * append-only events.
 *
 * 1. **Aggregate metadata** — modeled as [io.eventmint.es.domain.StreamRecord]
 * ([io.eventmint.es.domain.StreamRecord.version] is the only optimistic lock).
 *
 * 2. **events** — append-only [StreamEventRecord] rows without a per-event version; order by [StreamEventRecord.position].
 *    Each entry includes [EventRecord.contextId] (must match [EncodedEvent.contextId] on append).
 *    Associate events with the aggregate using [StreamEventRecord.streamId] / [StreamEventRecord.streamType]
 *    alongside the record.
 *
 * [append] must CAS [io.eventmint.es.domain.StreamRecord.version], insert events,
 * then bump that version by the event count in one transaction.
 *
 * Threading: methods are synchronous and may block. Implementations/callers should run these
 * operations on an I/O-appropriate executor in coroutine-based applications.
 */
interface EventStore {
    companion object {
        /** Default page size for [loadEventsPage] and current-state fold. */
        const val DEFAULT_LOAD_PAGE_SIZE: Int = 100
    }

    /**
     * Current [io.eventmint.es.domain.StreamRecord] for this aggregate,
     * or null if no metadata row exists.
     */
    fun loadStream(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): StreamRecord?

    /**
     * All [StreamEventRecord] rows for this aggregate, already ordered by ascending [StreamEventRecord.position].
     *
     * The returned list holds the full stream in memory. Prefer [loadEventsPage] when a caller
     * can consume one page at a time. Current-state load folds pages and does not keep this list.
     */
    fun loadEvents(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
    ): List<StreamEventRecord>

    /**
     * Returns at most [limit] stream rows strictly after [after], ordered by ascending position.
     *
     * `after = null` starts at the beginning of the stream. [Page.nextCursor] is the last
     * returned [StreamEventRecord.position], or null when the stream is exhausted.
     *
     * The default implementation slices [loadEvents] / [loadEventsAfterPosition].
     * SQL stores should override with a `LIMIT` query so each page stays bounded in memory.
     */
    fun loadEventsPage(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        limit: Int,
        after: Long? = null,
    ): Page<StreamEventRecord, Long> {
        require(limit > 0) { "limit must be greater than 0" }
        val rows =
            if (after == null) {
                loadEvents(aggregateId, aggregateType)
            } else {
                loadEventsAfterPosition(aggregateId, aggregateType, after)
            }
        return pageFromLookahead(rows.take(limit + 1), limit) { it.position }
    }

    /**
     * Resolved persisted row for [eventId] within this aggregate stream, or null if not found.
     * Default implementation scans [loadEvents]; SQL stores should override with an indexed lookup.
     */
    fun loadStreamEvent(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        eventId: EventId,
    ): StreamEventRecord? =
        loadEvents(aggregateId, aggregateType).firstOrNull { it.id == eventId }

    /**
     * [StreamEventRecord] rows for this aggregate with [StreamEventRecord.position]
     * strictly greater than [exclusiveMinPosition], ordered by ascending position.
     */
    fun loadEventsAfterPosition(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        exclusiveMinPosition: Long,
    ): List<StreamEventRecord>

    /**
     * Appends [encodedEvents] and advances [StreamRecord.version] when the current version
     * matches [expectedAggregateVersion]. Version increases by [encodedEvents] size.
     *
     * @param expectedAggregateVersion Last seen [StreamRecord.version].
     * @return Inserted rows and the new [StreamRecord.version] after commit.
     * @throws io.eventmint.domain.aggregate.AggregateOutOfDate when the version does not match.
     */
    fun append(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        expectedAggregateVersion: Long,
        encodedEvents: List<EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult

    /**
     * Creates the aggregate metadata row and initial events in one atomic operation.
     *
     * @return Inserted rows and the initial [StreamRecord.version] after commit
     *         (the number of events in the create).
     * @throws io.eventmint.domain.aggregate.AggregateAlreadyExists when the aggregate already exists.
     */
    fun createStream(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        encodedEvents: List<EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult
}
