package io.eventmint.cqrs.postgres

import io.eventmint.core.event.NotificationTopic
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotification
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.eventlog.postgres.JdbcPostgresNotificationPoll
import io.eventmint.eventlog.postgres.PostgresNotificationPoll
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Postgres `LISTEN`/`NOTIFY` hint source.
 *
 * Notify payloads are decimal `Long` positions. Constructing the notifier does not `LISTEN`.
 * Collecting [notifications] opens a poll; cancelling the flow closes it.
 * Catch-up does not collect this flow.
 *
 * @param openPoll Opens one poll for one live collection. Called when [notifications] is collected.
 * @param topic Channel passed through on each [CheckpointNotification].
 * @param pollTimeout How long one [PostgresNotificationPoll.poll] waits before trying again.
 */
class PostgresListenNotifier(
    private val openPoll: () -> PostgresNotificationPoll,
    private val topic: NotificationTopic,
    private val pollTimeout: Duration = 1.seconds,
) : CheckpointNotifier {
    /**
     * One-collection constructor for tests. Production JDBC uses [openPoll] so each live collection gets a fresh poll.
     *
     * @param poll Blocking wait for notify payloads. Closed when this collection is cancelled.
     */
    constructor(
        poll: PostgresNotificationPoll,
        topic: NotificationTopic,
        pollTimeout: Duration = 1.seconds,
    ) : this(
        openPoll = { poll },
        topic = topic,
        pollTimeout = pollTimeout,
    )

    /**
     * Hint stream for [topic]. Each payload is decoded to a `Long` position. The engine re-reads the log.
     *
     * @return Cold flow. Collecting it opens a poll and `LISTEN`s. Cancelling the flow closes an [AutoCloseable] poll.
     */
    override fun notifications(): Flow<CheckpointNotification> = callbackFlow {
        val poll = openPoll()
        val job = launch(Dispatchers.IO) {
            while (isActive) {
                val timeoutMillis = pollTimeout.inWholeMilliseconds
                    .coerceIn(1, Int.MAX_VALUE.toLong())
                    .toInt()
                val payloads = poll.poll(timeoutMillis)
                    ?: continue
                for (payload in payloads) {
                    send(CheckpointNotification(cursor = payload.toLong(), topic = topic))
                }
            }
        }
        awaitClose {
            job.cancel()
            (poll as? AutoCloseable)?.close()
        }
    }
}

/**
 * [PostgresListenNotifier] that `LISTEN`s on a dedicated JDBC connection from [dataSource].
 * The connection is opened when [PostgresListenNotifier.notifications] is collected, not when this function returns.
 * It is separate from the projector run-lock connection.
 *
 * @param dataSource Opens a `LISTEN` connection when the live flow is collected. Held until that flow is cancelled.
 * @param topic Channel name. Must be a single SQL identifier.
 * @param pollTimeout Wait for one poll before the loop asks again.
 */
fun postgresListenNotifier(
    dataSource: javax.sql.DataSource,
    topic: NotificationTopic,
    pollTimeout: Duration = 1.seconds,
): PostgresListenNotifier =
    PostgresListenNotifier(
        openPoll = { JdbcPostgresNotificationPoll(dataSource, topic) },
        topic = topic,
        pollTimeout = pollTimeout,
    )
