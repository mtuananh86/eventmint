/**
 * Product command DTOs and [ProductScope] mutation helpers.
 */
package io.eventmint.cqes.testing.domain.order

import io.eventmint.cqes.aggregate.appendMetadata
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.cqrs.command.CreateCommand
import io.eventmint.cqrs.command.UpdateCommand

internal data class CreateProduct(
    val sku: String,
    val name: String,
    val unitPriceCents: Int,
) : CreateCommand

internal data class RenameProduct(
    val name: String,
) : UpdateCommand

internal data class ChangeProductPrice(
    val unitPriceCents: Int,
) : UpdateCommand

internal fun ProductScope.createProduct(
    ctx: CommandContext,
    sku: String,
    name: String,
    unitPriceCents: Int,
) {
    require(sku.isNotBlank()) { "SKU is required" }
    require(name.isNotBlank()) { "Product name is required" }
    require(unitPriceCents >= 0) { "Price must be non-negative" }
    emit(
        ProductCreated(
            productId = id,
            sku = sku,
            name = name,
            unitPriceCents = unitPriceCents,
        ),
        ctx.appendMetadata(),
    )
}

internal fun ProductScope.renameProduct(ctx: CommandContext, name: String) {
    require(name.isNotBlank()) { "Product name is required" }
    if (root.name == name) return
    emit(ProductRenamed(name), ctx.appendMetadata())
}

internal fun ProductScope.changePrice(ctx: CommandContext, unitPriceCents: Int) {
    require(unitPriceCents >= 0) { "Price must be non-negative" }
    if (root.unitPriceCents == unitPriceCents) return
    emit(ProductPriceChanged(unitPriceCents), ctx.appendMetadata())
}

internal fun ProductScope.createProduct(ctx: CommandContext, cmd: CreateProduct) {
    createProduct(ctx, cmd.sku, cmd.name, cmd.unitPriceCents)
}

internal fun ProductScope.renameProduct(ctx: CommandContext, cmd: RenameProduct) {
    renameProduct(ctx, cmd.name)
}

internal fun ProductScope.changePrice(ctx: CommandContext, cmd: ChangeProductPrice) {
    changePrice(ctx, cmd.unitPriceCents)
}
