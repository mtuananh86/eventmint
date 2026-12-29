package io.eventmint.cqes.aggregate

import io.eventmint.core.types.ids.Identifier
import io.eventmint.core.util.Disposable
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot

/**
 * Internal contract for a buffered aggregate scope.
 *
 * Combines the full [MutableAggregateScope] mutation surface with:
 * - [BufferedScopeFlush] — persist all staged batches and return the commit result.
 * - [Disposable] — abandon all staged work without persisting (on error or cancel).
 *
 * The concrete implementation is [DefaultBufferedAggregateScope]. [io.eventmint.cqes.handler.AggregateHandler]
 * depends on this interface rather than the concrete class.
 *
 * Lifecycle: emit while the scope is open; one successful or failed flush ends staging; dispose
 * abandons staged work. After flush or dispose, further emit and flush calls fail. Dispose after
 * flush is allowed so callers can clean up. The scope is not thread-safe.
 */
internal interface BufferedAggregateScope<
    AR : AggregateRoot,
    E : AggregateEvent,
    ID : Identifier,
> :
    MutableAggregateScope<AR, E, ID>,
    BufferedScopeFlush<ID>,
    Disposable
