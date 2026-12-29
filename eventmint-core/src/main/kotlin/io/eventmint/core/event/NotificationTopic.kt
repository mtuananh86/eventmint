package io.eventmint.core.event

/**
 * Channel name for a live hint stream. Adapters map this onto `LISTEN`/`NOTIFY`, a Kafka topic, or similar.
 * The value is a single SQL identifier so it can be used in `LISTEN` without quoting.
 */
data class NotificationTopic(
    val channel: String,
) {
    init {
        require(CHANNEL.matches(channel)) {
            "Notification channel must be a single identifier, got '$channel'"
        }
    }

    companion object {
        private val CHANNEL = Regex("^[A-Za-z_][A-Za-z0-9_]*$")
    }
}
