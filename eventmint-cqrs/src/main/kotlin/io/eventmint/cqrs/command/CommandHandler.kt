package io.eventmint.cqrs.command

/**
 * The primary abstraction for command handling.
 *
 * A single implementation handles exactly one command type [C] and may return any result as [Any?].
 * The caller receives that result from [io.eventmint.cqrs.command.CommandBus.dispatch].
 *
 * Declared as a `fun interface` so it can be expressed as:
 *   - A class (component style, preferred for complex handlers)
 *   - Built via [buildCommandHandler] (DSL style, mirrors `buildEventHandler`)
 *   - A lambda or method reference (inline / test usage)
 *
 * Returning a typed result — class style:
 * ```
 * data class OrderCreatedResult(val orderId: String, val version: Long)
 *
 * class CreateOrderCommandHandler(
 *     private val orders: OrderRepository,
 * ) : CommandHandler<CreateOrderCommand> {
 *
 *     override suspend fun handle(context: CommandContext, command: CreateOrderCommand): Any? {
 *         val order = orders.create(command)
 *         return OrderCreatedResult(order.id, order.version)
 *     }
 * }
 *
 * val result = bus.dispatch(ctx, CreateOrderCommand("o-1")) as OrderCreatedResult
 * ```
 *
 * Returning a result — lambda style:
 * ```
 * bus.register<CreateOrderCommand>(CommandHandler { ctx, cmd ->
 *     orders.create(cmd)  // returns OrderCreatedResult
 * })
 * val result = bus.dispatch(ctx, CreateOrderCommand("o-1")) as OrderCreatedResult
 * ```
 *
 * Handlers that have no meaningful result simply return [Unit] (or omit the return statement),
 * and callers that don't need the result just ignore the return value of [io.eventmint.cqrs.command.CommandBus.dispatch].
 */
fun interface CommandHandler<in C : Command> {
    /**
     * Handles [command] in the given [context] and returns the handler result as [Any?].
     *
     * Handlers with no meaningful result may return [Unit] or omit the return statement.
     * Callers that need a typed result cast the return value of [io.eventmint.cqrs.command.CommandBus.dispatch].
     */
    suspend fun handle(context: CommandContext, command: C): Any?
}
