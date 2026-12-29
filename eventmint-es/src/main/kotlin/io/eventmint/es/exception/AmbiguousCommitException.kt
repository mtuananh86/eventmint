package io.eventmint.es.exception

import io.eventmint.core.exception.EventMintException
import io.eventmint.core.types.ids.EventId

/**
 * The store could not tell whether this write committed.
 *
 * [eventIds] are the ids generated for this persist attempt. Do not retry the command as a
 * confirmed rollback. Resolve those ids on the writer database first. A later retry that
 * re-encodes events creates new ids and cannot use this list unless the caller kept it.
 */
class AmbiguousCommitException(
    val eventIds: List<EventId>,
    message: String,
    cause: Throwable? = null,
) : EventMintException(message, cause)
