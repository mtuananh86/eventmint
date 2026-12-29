/**
 * Order line command DTOs and [OrderDetailScope] mutation helpers.
 */
package io.eventmint.cqes.testing.domain.order

import io.eventmint.cqes.aggregate.appendMetadata
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.cqrs.command.CreateCommand
import io.eventmint.cqrs.command.UpdateCommand

internal data class CreateOrderDetail(
    val orderId: OrderId,
    val productId: ProductId,
    val quantity: Int,
    val unitPriceCents: Int,
) : CreateCommand

internal data class ChangeOrderDetailQuantity(
    val quantity: Int,
) : UpdateCommand

internal fun OrderDetailScope.createOrderDetail(
    ctx: CommandContext,
    orderId: OrderId,
    productId: ProductId,
    quantity: Int,
    unitPriceCents: Int,
) {
    require(quantity > 0) { "Quantity must be positive" }
    require(unitPriceCents >= 0) { "Unit price must be non-negative" }
    emit(
        OrderDetailCreated(
            detailId = id,
            orderId = orderId,
            productId = productId,
            quantity = quantity,
            unitPriceCents = unitPriceCents,
        ),
        ctx.appendMetadata(),
    )
}

internal fun OrderDetailScope.changeQuantity(ctx: CommandContext, quantity: Int) {
    require(quantity > 0) { "Quantity must be positive" }
    if (root.quantity == quantity) return
    emit(OrderDetailQuantityChanged(quantity), ctx.appendMetadata())
}

internal fun OrderDetailScope.createOrderDetail(ctx: CommandContext, cmd: CreateOrderDetail) {
    createOrderDetail(
        ctx,
        cmd.orderId,
        cmd.productId,
        cmd.quantity,
        cmd.unitPriceCents,
    )
}

internal fun OrderDetailScope.changeQuantity(ctx: CommandContext, cmd: ChangeOrderDetailQuantity) {
    changeQuantity(ctx, cmd.quantity)
}
