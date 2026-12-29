package io.eventmint.cqes.testing.domain.business

import io.eventmint.core.metadata.MetadataKey

/**
 * Strongly typed results returned from business command flows.
 */
internal data class RegisterBusinessResult(
    val id: BusinessId,
    val version: Long,
)

internal data class RenameBusinessResult(
    val id: BusinessId,
    val name: String,
    val version: Long,
)

internal data class RefinedBusinessResult(
    val id: BusinessId,
    val name: String,
    val bio: String,
    val logoImageId: String?,
    val version: Long,
)

/**
 * Outcome written to [io.eventmint.cqrs.command.CommandContext.metadata]
 * when a command handler needs to return structured results through the context.
 */
internal data class BusinessCommandOutcome(
    val registered: RegisterBusinessResult? = null,
    val renamed: RenameBusinessResult? = null,
    val refined: RefinedBusinessResult? = null,
) {
    init {
        require(registered != null || renamed != null || refined != null) {
            "BusinessCommandOutcome must carry at least one result"
        }
    }
}

internal object BusinessCommandMetadataKeys {
    val outcome: MetadataKey<BusinessCommandOutcome> =
        MetadataKey.of(
            "cqes.test.business.commandOutcome",
            BusinessCommandOutcome::class,
            "Business command outcome written by the handler",
        )
}
