package io.eventmint.domain.aggregate

import io.eventmint.core.types.ids.Identifier

/**
 * Shared decision surface for one aggregate id.
 *
 * Event-sourced scopes and current-state scopes both expose [id], [version], and [root].
 * An extension function declared on this type can use only those members, and it applies to
 * every scope that extends this contract — call it on the subtype with no extra adapter.
 *
 * [version] is the optimistic concurrency token of the persisted aggregate. It is `0` when
 * that aggregate has not been persisted yet.
 *
 * [root] is the aggregate root this scope exposes for the decision. A scope may leave [root]
 * unavailable until the aggregate exists, for example a create that has not been written yet.
 *
 * A scope belongs to one execution flow. It is not thread-safe and must not be shared across
 * concurrent command executions. The concurrency boundary is the aggregate persist, protected by
 * optimistic versioning, not by locking the scope.
 */
interface BaseAggregateScope<
    AR : AggregateRoot,
    ID : Identifier,
> {
    val id: ID

    val version: Long

    val root: AR
}
