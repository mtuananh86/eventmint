package io.eventmint.eventlog.postgres

import io.eventmint.core.event.NotificationTopic
import org.postgresql.PGConnection
import java.sql.Connection
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

/**
 * Blocks until a `NOTIFY` payload arrives or [timeoutMillis] elapses.
 * Null means the wait ended with no payload.
 */
fun interface PostgresNotificationPoll {
    /**
     * Waits up to [timeoutMillis] for notify payloads.
     *
     * @param timeoutMillis Maximum wait. The JDBC poll uses this as its timeout.
     * @return Payloads received, or null when the wait ended with none.
     */
    fun poll(timeoutMillis: Int): List<String>?
}

/**
 * `LISTEN` on one dedicated connection. [poll] uses `PGConnection.getNotifications`.
 * Create the poll when a live collection starts. Close it when that collection ends.
 * This connection is not the projector run-lock connection.
 *
 * @param dataSource Checked out once and held until [close].
 * @param topic Channel issued as `LISTEN`. Must already be a single SQL identifier.
 */
class JdbcPostgresNotificationPoll(
    dataSource: DataSource,
    topic: NotificationTopic,
) : PostgresNotificationPoll,
    AutoCloseable {
    private val connection: Connection
    private val postgres: PGConnection
    private val closed = AtomicBoolean(false)

    init {
        val opened = dataSource.connection
        try {
            opened.autoCommit = true
            postgres = opened.unwrap(PGConnection::class.java)
            opened.createStatement().use { statement ->
                statement.execute("LISTEN ${topic.channel}")
            }
            connection = opened
        } catch (error: Throwable) {
            try {
                opened.close()
            } catch (closeError: Throwable) {
                error.addSuppressed(closeError)
            }
            throw error
        }
    }

    /**
     * @param timeoutMillis Passed to `PGConnection.getNotifications`.
     * @return Notify payloads, or null when none arrived before the timeout.
     */
    override fun poll(timeoutMillis: Int): List<String>? {
        val notes = postgres.getNotifications(timeoutMillis) ?: return null
        if (notes.isEmpty()) return null
        return notes.map { it.parameter ?: "" }
    }

    /**
     * Stops `LISTEN` and returns the dedicated connection. Safe to call more than once.
     * `UNLISTEN` runs first so a pooled connection does not keep the previous channel.
     */
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            try {
                connection.createStatement().use { statement ->
                    statement.execute("UNLISTEN *")
                }
            } catch (_: Exception) {
                // The session may already be gone; closing the connection still releases it.
            }
            connection.close()
        }
    }
}
