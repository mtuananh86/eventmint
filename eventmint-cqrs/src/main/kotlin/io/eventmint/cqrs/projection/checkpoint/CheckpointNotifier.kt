package io.eventmint.cqrs.projection.checkpoint

import io.eventmint.core.event.NotificationTopic
import kotlinx.coroutines.flow.Flow

/**
 * A wake hint. The engine re-reads its own source up to that source's current tail;
 * the payload is not an event batch.
 * [cursor] is informational. It may belong to another log on a shared channel,
 * so engines never use it as a barrier.
 */
data class CheckpointNotification(
    val cursor: Long,
    val topic: NotificationTopic? = null,
)

/**
 * Optional live hint source beside a
 * [io.eventmint.cqrs.projection.source.CheckpointedEventSource].
 * A null notifier on a run request means poll-only.
 * Hint payloads are `Long` log positions.
 */
fun interface CheckpointNotifier {
    /**
     * Wake hints. The engine re-reads its source up to the current tail after each one.
     *
     * @return Cold flow of positions. A null notifier on the engine means this flow
     * is absent and the live loop polls.
     */
    fun notifications(): Flow<CheckpointNotification>
}
