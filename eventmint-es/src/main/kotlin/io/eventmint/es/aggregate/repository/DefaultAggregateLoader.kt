package io.eventmint.es.aggregate.repository

import io.eventmint.core.util.withProps
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.aggregate.InvalidAggregateReplay
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.event.repository.EventStore
import io.github.oshai.kotlinlogging.KotlinLogging

/**
 * Loads current aggregate state by folding [EventStore.loadEventsPage] pages.
 *
 * The loader does not retain replayed history on [Aggregate.eventRecords] or [Aggregate.events].
 * Callers that need history read [EventStore.loadEventsPage]. After a later append, scopes attach
 * only the newly appended rows.
 */
internal class DefaultAggregateLoader(
    private val eventStore: EventStore,
) : AggregateLoader {
    private val logger = KotlinLogging.logger {}

    override fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy,
    ): Aggregate<AR, E> {
        val aggregateMeta =
            eventStore.loadStream(id, def.type)
                ?: throw AggregateNotFound(id)

        var after: Long? = null
        var root: AR? = null
        var sawAnyRow = false
        var firstType: String? = null
        var decodeIndex = 0
        while (true) {
            val page =
                eventStore.loadEventsPage(
                    id,
                    def.type,
                    EventStore.DEFAULT_LOAD_PAGE_SIZE,
                    after,
                )
            for (record in page.items) {
                sawAnyRow = true
                if (firstType == null) {
                    firstType = record.type
                }
                val event = decodeDomainEvent(id, def, record, decodeIndex)
                decodeIndex += 1
                root =
                    if (root == null) {
                        def.create(event)
                    } else {
                        def.update(root, event)
                    }
            }
            val next = page.nextCursor ?: break
            after = next
        }
        if (!sawAnyRow) {
            throw AggregateNotFound(id)
        }
        val folded =
            root
                ?: throw InvalidAggregateReplay(
                    id = id,
                    got = firstType ?: error("missing first event type"),
                    want = null,
                )

        return Aggregate(
            root = folded,
            id = id,
            definition = def,
            version = aggregateMeta.version,
            loadStrategy = loadStrategy,
            eventRecords = emptyList(),
            events = emptyList(),
            encodedEvents = emptyList(),
        )
    }

    private fun <AR : AggregateRoot, E : AggregateEvent> decodeDomainEvent(
        aggregateId: AggregateId,
        def: AggregateDefinition<AR, E>,
        record: StreamEventRecord,
        index: Int,
    ): E =
        try {
            def.eventCodec.decode(record)
        } catch (t: Throwable) {
            logger.warn(t) {
                "Failed to decode event"
                    .withProps(
                        "aggregateId" to aggregateId.value,
                        "aggregateType" to def.type,
                        "index" to index,
                        "eventType" to record.type,
                    )
                    .toString()
            }
            throw InvalidAggregateReplay(
                id = aggregateId,
                got = record.type,
                want = null,
            )
        }
}
