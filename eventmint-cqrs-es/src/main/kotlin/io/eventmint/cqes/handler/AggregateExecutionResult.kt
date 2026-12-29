package io.eventmint.cqes.handler

import io.eventmint.core.types.ids.Identifier
import io.eventmint.cqes.aggregate.AggregateCommitResult

/**
 * Value returned from [AggregateHandler.create] / [AggregateHandler.update]
 * after a successful flush.
 */
data class AggregateExecutionResult<out R, ID : Identifier>(
    val value: R,
    val commitResult: AggregateCommitResult<ID>,
)
