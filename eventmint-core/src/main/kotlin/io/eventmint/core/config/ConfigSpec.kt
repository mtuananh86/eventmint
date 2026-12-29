package io.eventmint.core.config

/**
 * Declares which [ConfigKey] entries a component understands for documentation, tooling,
 * and discoverability.
 *
 * This is **schema only**: it does not hold runtime values. Actual validation logic belongs
 * in the component that reads the matching [Config]. Keep [keys] and validation rules aligned.
 *
 * @property keys Supported keys, usually defined as constants on a companion or `object`.
 */
data class ConfigSpec(
    val keys: List<ConfigKey<*>> = emptyList(),
) {
    companion object {
        /** Empty schema with no declared keys. */
        val EMPTY = ConfigSpec()
    }
}
