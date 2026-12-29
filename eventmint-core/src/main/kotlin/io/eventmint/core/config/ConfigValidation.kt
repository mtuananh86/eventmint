package io.eventmint.core.config

/**
 * Outcome of validating provider configuration (or a full [io.eventmint.core.bus.EventBusDefinition])
 * before creating a bus instance.
 *
 * @property valid `true` when validation passed with no errors.
 * @property errors Collected issues; empty when [valid] is `true`.
 */
data class ConfigValidationResult(
    val valid: Boolean,
    val errors: List<ConfigValidationError> = emptyList(),
) {
    companion object {
        /** Successful validation with no errors. */
        fun valid(): ConfigValidationResult =
            ConfigValidationResult(valid = true)

        /** Failed validation with the given [errors]. */
        fun invalid(errors: List<ConfigValidationError>): ConfigValidationResult =
            ConfigValidationResult(valid = false, errors = errors)
    }
}

/**
 * A single configuration validation failure.
 *
 * @property key Logical config key name (typically a [ConfigKey.name]) related to the error.
 * @property message Human-readable explanation suitable for logs or UI.
 */
data class ConfigValidationError(
    val key: String,
    val message: String,
)
