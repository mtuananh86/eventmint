package io.eventmint.cqes.aggregate

import io.eventmint.core.types.ids.Identifier
import io.eventmint.es.aggregate.repository.AggregateAppendResult

/**
 * Outcome of committing buffered work for one aggregate (explicit [AggregateSessionScope.commit] or auto-commit
 * after a managed block).
 *
 * [aggregateId] is always the domain id for the session ([io.eventmint.cqes.aggregate.AggregateScope.id]).
 *
 * When [results] is non-empty, [finalVersion] equals [AggregateAppendResult.newVersion] of the last successful
 * store step in [results], and [committed] is true.
 *
 * An **update** session may [commit] with no staged events: [results] is empty, [committed] is false, and
 * [finalVersion] is the current persisted stream version (requires a load).
 *
 * A **create** session must not commit with no staged events: implementations throw [IllegalStateException].
 */
data class AggregateCommitResult<ID : Identifier>(
    val aggregateId: ID,
    val results: List<AggregateAppendResult>,
    val finalVersion: Long?,
    val committed: Boolean,
)
