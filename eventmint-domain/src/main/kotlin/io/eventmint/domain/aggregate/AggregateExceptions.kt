package io.eventmint.domain.aggregate

import io.eventmint.core.exception.EventMintException
import io.eventmint.core.util.withProps
import io.eventmint.domain.types.ids.AggregateId

/**
 * Base type for standard aggregate write errors.
 *
 * Event-sourced stores, state stores, and command handlers throw these same types
 * so callers can catch one hierarchy. [id] is the aggregate that failed.
 *
 * Retry only [AggregateOutOfDate]: reload, decide again, and retry.
 * [AggregateAlreadyExists], [AggregateNotFound], and [InvalidAggregateReplay]
 * fail the same way on retry until the caller changes the id, creates the
 * aggregate, or repairs the stored events.
 */
sealed class AggregateException(
    val id: AggregateId,
    message: String,
    cause: Throwable? = null,
) : EventMintException(message, cause)

/**
 * Create found an aggregate with this id already.
 *
 * Retrying the same create fails the same way. Use a new id, or update the existing aggregate.
 */
class AggregateAlreadyExists(
    id: AggregateId,
    cause: Throwable? = null,
) : AggregateException(id, "Aggregate with this ID already exists|id:$id", cause)

/**
 * Load or update found no aggregate with this id.
 *
 * The metadata row is missing, or the history is empty when a non-empty history is required.
 * Retrying the same call fails the same way. Create the aggregate first, or fix the id.
 */
class AggregateNotFound(
    id: AggregateId,
    cause: Throwable? = null,
) : AggregateException(id, "No such aggregate|id:$id", cause)

/**
 * The aggregate exists, but its stored events could not be decoded or replayed.
 *
 * [got] is the event type or stream state that was read. [want] is the type or state the loader required,
 * or `null` when the loader had no single expected type.
 *
 * This is the EventMint name for an invalid aggregate stream. Retrying fails the same way until the
 * stored events or the codec are repaired.
 */
class InvalidAggregateReplay(
    id: AggregateId,
    val got: String,
    val want: String?,
    cause: Throwable? = null,
) : AggregateException(
        id,
        "Invalid constructor event".withProps("id" to id, "type" to got, "desiredClass" to want).toString(),
        cause,
    )

/**
 * The aggregate version no longer matched the version the caller expected.
 *
 * Another writer moved the aggregate first. Reload, decide again, and retry with the current version.
 * [expectedVersion] and [actualVersion] are set when the store knows both values.
 */
class AggregateOutOfDate(
    id: AggregateId,
    val expectedVersion: Long? = null,
    val actualVersion: Long? = null,
    cause: Throwable? = null,
) : AggregateException(id, outOfDateMessage(id, expectedVersion, actualVersion), cause)

private fun outOfDateMessage(
    id: AggregateId,
    expectedVersion: Long?,
    actualVersion: Long?,
): String {
    val versions = when {
        expectedVersion != null && actualVersion != null -> {
            " version is $actualVersion, expected $expectedVersion."
        }

        expectedVersion != null -> {
            " expected version $expectedVersion."
        }

        actualVersion != null -> {
            " version is $actualVersion."
        }

        else -> {
            ""
        }
    }
    return "Aggregate with ID $id is out-of-date (aggregate version mismatch).$versions Cancelling append."
}
