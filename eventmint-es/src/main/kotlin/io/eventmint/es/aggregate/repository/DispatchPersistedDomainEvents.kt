package io.eventmint.es.aggregate.repository

import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.es.event.repository.StreamPublishDelivery
import io.eventmint.es.exception.AggregateDeliveryFailed

/**
 * Dispatches domain deliveries after a successful persist.
 *
 * Handler failures become [AggregateDeliveryFailed] so callers can see that the
 * write already committed. JVM [Error] and cancellation propagate unchanged.
 */
internal fun EventDispatcher.dispatchPersistedDomainEvents(
    deliveries: List<StreamPublishDelivery>,
    metadata: EventMetadata = EmptyEventMetadata,
    persistedResult: () -> AggregateAppendResult,
) {
    try {
        dispatch(
            deliveries.map { delivery ->
                DispatchedEvent(event = delivery.event, metadata = metadata)
            },
        )
    } catch (cancelled: java.util.concurrent.CancellationException) {
        throw cancelled
    } catch (fatal: Error) {
        throw fatal
    } catch (failure: Throwable) {
        val result = persistedResult()
        throw AggregateDeliveryFailed(
            result = result,
            eventIds = result.appendedEvents.map { it.id },
            cause = failure,
        )
    }
}
