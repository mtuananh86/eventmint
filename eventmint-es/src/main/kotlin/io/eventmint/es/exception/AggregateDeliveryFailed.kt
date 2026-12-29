package io.eventmint.es.exception

import io.eventmint.core.exception.EventMintException
import io.eventmint.core.types.ids.EventId
import io.eventmint.es.aggregate.repository.AggregateAppendResult

/**
 * Domain events were persisted, then in-process delivery failed.
 *
 * The write is already committed. Callers must not retry the original command as though
 * persistence had failed. [result] is the successful create or append outcome available when
 * delivery failed. [eventIds] are the persisted domain event ids from that write.
 *
 * [partialDeliveryPossible] is true because the default in-memory dispatcher is fail-fast:
 * earlier handlers in the same batch may already have run. This error does not provide
 * durable delivery retry. Re-dispatching the batch invokes every matching handler again.
 */
class AggregateDeliveryFailed(
    val result: AggregateAppendResult,
    val eventIds: List<EventId>,
    val partialDeliveryPossible: Boolean = true,
    cause: Throwable,
) : EventMintException(
        "Domain events persisted; in-process delivery failed",
        cause,
    )
