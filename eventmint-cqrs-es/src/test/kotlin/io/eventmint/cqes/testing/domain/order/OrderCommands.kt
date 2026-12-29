/**
 * Order command DTOs and [OrderScope] mutation helpers.
 */
package io.eventmint.cqes.testing.domain.order

import io.eventmint.cqes.aggregate.appendMetadata
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.cqrs.command.CreateCommand
import io.eventmint.cqrs.command.UpdateCommand

internal data class CreateOrder(
    val customerId: String,
) : CreateCommand

internal object SubmitOrder : UpdateCommand

internal fun OrderScope.createOrder(ctx: CommandContext, customerId: String) {
    require(customerId.isNotBlank()) { "Customer id is required" }
    emit(OrderCreated(orderId = id, customerId = customerId), ctx.appendMetadata())
}

internal fun OrderScope.submitOrder(ctx: CommandContext) {
    check(root.status == OrderStatus.OPEN) { "Order is already submitted" }
    emit(OrderSubmitted(), ctx.appendMetadata())
}

internal fun OrderScope.createOrder(ctx: CommandContext, cmd: CreateOrder) {
    createOrder(ctx, cmd.customerId)
}

internal fun OrderScope.submitOrder(ctx: CommandContext, cmd: SubmitOrder) {
    submitOrder(ctx)
}
