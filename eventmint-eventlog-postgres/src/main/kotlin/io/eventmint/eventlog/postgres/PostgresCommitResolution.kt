package io.eventmint.eventlog.postgres

/**
 * Commit acknowledgement was lost after the write statements succeeded.
 *
 * The owned transaction resolver looks up [result] event ids on the writer database.
 * Callers of the connection-joining write form own this uncertainty themselves.
 */
internal class PostgresCommitFailed(
    val result: Any?,
    cause: Throwable,
) : RuntimeException("commit acknowledgement lost", cause)

/**
 * Outcome of looking up one write's event ids on the writer database.
 */
internal sealed interface PostgresEventIdResolution {
    data object AllPresent : PostgresEventIdResolution

    data object NonePresent : PostgresEventIdResolution

    data class PartialPresent(
        val foundEventIds: List<String>,
    ) : PostgresEventIdResolution

    data class LookupFailed(
        val cause: Throwable,
    ) : PostgresEventIdResolution
}

/**
 * The owned write's commit outcome is still unknown.
 *
 * Do not retry this write as a confirmed rollback. Resolve [eventIds] on the writer database
 * first. [foundEventIds] is empty when the lookup itself failed.
 */
class PostgresAmbiguousCommit(
    val eventIds: List<String>,
    val foundEventIds: List<String>,
    cause: Throwable,
) : IllegalStateException(
        "commit outcome is unknown for event ids $eventIds",
        cause,
    )

internal fun resolveOwnedWrite(
    log: PostgresEventLogWriter,
    eventIds: List<String>,
    streamId: String,
    commitFailed: PostgresCommitFailed,
): PostgresAppendResult {
    val committed = commitFailed.result as PostgresAppendResult
    return when (val resolution = log.resolveEventIds(eventIds, streamId)) {
        PostgresEventIdResolution.AllPresent -> {
            committed
        }

        PostgresEventIdResolution.NonePresent -> {
            throw commitFailed.cause ?: commitFailed
        }

        is PostgresEventIdResolution.PartialPresent -> {
            throw PostgresAmbiguousCommit(
                eventIds = eventIds,
                foundEventIds = resolution.foundEventIds,
                cause = commitFailed.cause ?: commitFailed,
            )
        }

        is PostgresEventIdResolution.LookupFailed -> {
            throw PostgresAmbiguousCommit(
                eventIds = eventIds,
                foundEventIds = emptyList(),
                cause = resolution.cause,
            )
        }
    }
}
