/**
 * Command DTOs (for buses / handlers) and [BusinessScope] extensions.
 *
 * **Domain-first API:** [createBusiness], [rename], [updateBio], [updateLogo] take [io.eventmint.cqrs.command.CommandContext]
 * first and use [io.eventmint.cqes.aggregate.appendMetadata] for persistence metadata on [emit].
 */
package io.eventmint.cqes.testing.domain.business

import io.eventmint.cqes.aggregate.appendMetadata
import io.eventmint.cqes.handler.AggregateHandler
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.cqrs.command.CreateCommand
import io.eventmint.cqrs.command.UpdateCommand

internal data class CreateBusiness(
    val name: String,
) : CreateCommand

internal data class RenameBusiness(
    val name: String,
) : UpdateCommand

internal data class UpdateBusinessBio(
    val bio: String,
) : UpdateCommand

internal data class UpdateBusinessLogo(
    val logoImageId: String?,
) : UpdateCommand

// ── Domain mutation (no command DTOs) ─────────────────────────────────────────────────────────

internal fun BusinessScope.createBusiness(
    ctx: CommandContext,
    name: String,
    namePolicy: BusinessNamePolicy = NonBlankBusinessNamePolicy,
): BusinessId {
    namePolicy.validate(name)
    emit(
        BusinessCreated(businessId = id, name = name),
        ctx.appendMetadata(),
    )
    return id
}

internal fun BusinessScope.rename(
    ctx: CommandContext,
    name: String,
    namePolicy: BusinessNamePolicy = NonBlankBusinessNamePolicy,
): BusinessScope {
    namePolicy.validate(name)
    if (root.name == name) {
        return this
    }
    emit(BusinessRenamed(name), ctx.appendMetadata())
    return this
}

internal fun BusinessScope.updateBio(ctx: CommandContext, bio: String): BusinessScope {
    if (root.bio == bio) {
        return this
    }
    emit(BusinessBioUpdated(bio), ctx.appendMetadata())
    return this
}

internal fun BusinessScope.updateLogo(ctx: CommandContext, logoImageId: String?): BusinessScope {
    val normalized = logoImageId?.takeIf { it.isNotBlank() }
    if (root.logoImageId == normalized) {
        return this
    }
    emit(BusinessLogoUpdated(normalized), ctx.appendMetadata())
    return this
}

// ── Thin adapters: command DTO → domain API ───────────────────────────────────────────────────

internal fun BusinessScope.createBusiness(
    ctx: CommandContext,
    cmd: CreateBusiness,
    namePolicy: BusinessNamePolicy = NonBlankBusinessNamePolicy,
): BusinessId = createBusiness(ctx, cmd.name, namePolicy)

internal fun BusinessScope.rename(
    ctx: CommandContext,
    cmd: RenameBusiness,
    namePolicy: BusinessNamePolicy = NonBlankBusinessNamePolicy,
): BusinessScope = rename(ctx, cmd.name, namePolicy)

internal fun BusinessScope.updateBio(ctx: CommandContext, cmd: UpdateBusinessBio): BusinessScope =
    updateBio(ctx, cmd.bio)

internal fun BusinessScope.updateLogo(ctx: CommandContext, cmd: UpdateBusinessLogo): BusinessScope =
    updateLogo(ctx, cmd.logoImageId)
