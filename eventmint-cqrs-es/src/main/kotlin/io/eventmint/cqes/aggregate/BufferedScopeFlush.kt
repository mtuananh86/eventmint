package io.eventmint.cqes.aggregate

import io.eventmint.core.types.ids.Identifier
import io.eventmint.core.util.Disposable
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot

/**
 * Flush capability for a buffered aggregate scope.
 *
 * Persists all staged event batches to the store and returns an [AggregateCommitResult]
 * describing what was written. Named after the persistence-context flush semantic: staged
 * in-memory work is synchronised to the underlying event store in one operation, analogous
 * to Hibernate's session flush.
 *
 * Unlike a Hibernate flush, [flush] is **terminal** — the scope must not be used after a
 * successful call. If no batches are staged on the create path, the store call is skipped and
 * the caller should treat the scope as invalid.
 *
 * [createMode] distinguishes the two persistence routes:
 * - `true` — first batch uses [io.eventmint.es.aggregate.repository.AggregateStore.create]; subsequent
 *   batches in the same flush use [io.eventmint.es.aggregate.repository.AggregateStore.append].
 * - `false` — all batches use [io.eventmint.es.aggregate.repository.AggregateStore.append] with
 *   optimistic version chaining from the version loaded at construction.
 *
 * Specific to the aggregate scope lifecycle in `eventmint-cqrs-es`; not a general-purpose
 * flush abstraction.
 */
internal interface BufferedScopeFlush<ID : Identifier> {
    /**
     * `true` when this scope was opened with **create intent**:
     * no store load at construction; first persistence uses `store.create(...)`.
     *
     * `false` when this scope was opened with **update intent**:
     * aggregate loaded at construction; all persistence uses `store.append(...)`.
     */
    val createMode: Boolean

    /**
     * Persist all staged event batches to the store.
     *
     * Terminal — do not call more than once per scope instance.
     * On create mode, requires at least one [AggregateScope.emit] before calling.
     */
    fun flush(): AggregateCommitResult<ID>
}
