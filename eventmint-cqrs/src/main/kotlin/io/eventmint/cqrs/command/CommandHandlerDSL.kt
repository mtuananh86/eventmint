package io.eventmint.cqrs.command

/**
 * Builds a [CommandHandler] from a method reference or lambda, mirroring `buildEventHandler`
 * on projectors.
 *
 * Register with **`handle(::yourMethod)`**; the command type [C] is inferred from
 * the type parameter — no extra annotation or lambda wrapper needed.
 *
 * All handler shapes that return [Unit] are accepted. Handlers may also return a typed result
 * as [Any?] — the built [CommandHandler] propagates whatever the registered function returns,
 * and [io.eventmint.cqrs.command.CommandBus.dispatch] surfaces it to the caller.
 *
 * Supported handler shapes (all [Unit]-returning variants; also accepted: `-> Any?` variants):
 * - **`(C) -> Unit`** — command only, non-suspend.
 * - **`(CommandContext, C) -> Unit`** — context-first (matches [CommandHandler]), non-suspend.
 * - **`(C, CommandContext) -> Unit`** — command-first (legacy ergonomics), non-suspend.
 * - **`suspend (C) -> Unit`** — command only, suspend.
 * - **`suspend (CommandContext, C) -> Unit`** — context-first, suspend (most common).
 * - **`suspend (C, CommandContext) -> Unit`** — command-first, suspend.
 *
 * Example — returning a typed result via method reference:
 * ```
 * data class OrderCreatedResult(val id: String)
 *
 * class CreateOrderCommandHandler(
 *     private val orders: OrderRepository,
 * ) : CommandHandler<CreateOrderCommand> {
 *
 *     private val handler = buildCommandHandler<CreateOrderCommand> {
 *         handle(::onCreate)
 *     }
 *
 *     override suspend fun handle(context: CommandContext, command: CreateOrderCommand) =
 *         handler.handle(context, command)
 *
 *     private suspend fun onCreate(context: CommandContext, command: CreateOrderCommand): Any? {
 *         val order = orders.create(command)
 *         return OrderCreatedResult(order.id)
 *     }
 * }
 * ```
 */
fun <C : Command> buildCommandHandler(
    block: CommandHandlerScope<C>.() -> Unit,
): CommandHandler<C> = CommandHandlerScope<C>().apply(block).build()

class CommandHandlerScope<C : Command> internal constructor() {
    private var invoker: (suspend (CommandContext, C) -> Any?)? = null

    /** Command only — context not needed. Result is [Unit]; callers that need a typed result use a suspend `-> Any?` overload. */
    fun handle(handler: (C) -> Unit) =
        register { _, cmd -> handler(cmd) }

    /** Context + command — matches [CommandHandler.handle] parameter order. */
    @JvmName("handleContextFirst")
    fun handle(handler: (CommandContext, C) -> Unit) =
        register { ctx, cmd -> handler(ctx, cmd) }

    /** Command + context — legacy order; adapted to [CommandHandler] at build time. */
    @JvmName("handleCommandFirst")
    fun handle(handler: (C, CommandContext) -> Unit) =
        register { ctx, cmd -> handler(cmd, ctx) }

    /**
     * Suspend variant — command only.
     *
     * `@JvmName` disambiguates from `(CommandContext, C) -> Unit`: both erase to
     * `Function2` on the JVM because suspend adds an implicit `Continuation` parameter.
     */
    @JvmName("handleSuspendCommandOnly")
    fun handle(handler: suspend (C) -> Unit) =
        register { _, cmd -> handler(cmd) }

    /**
     * Suspend — context first (typical for method references returning [Unit]).
     * For method references returning a typed result, use the `-> Any?` overload.
     */
    @JvmName("handleSuspendContextFirst")
    fun handle(handler: suspend (CommandContext, C) -> Unit) =
        register { ctx, cmd -> handler(ctx, cmd) }

    /** Suspend — command first (legacy). */
    fun handle(handler: suspend (C, CommandContext) -> Unit) =
        register { ctx, cmd -> handler(cmd, ctx) }

    /**
     * Suspend — context first, returning [Any?] directly.
     * Use for method references whose return value should be propagated through
     * [io.eventmint.cqrs.command.CommandBus.dispatch].
     */
    @JvmName("handleSuspendContextFirstResult")
    fun handle(handler: suspend (CommandContext, C) -> Any?) =
        register(handler)

    private fun register(fn: suspend (CommandContext, C) -> Any?) {
        check(invoker == null) {
            "Only one handler can be registered per buildCommandHandler block"
        }
        invoker = fn
    }

    internal fun build(): CommandHandler<C> {
        val fn = checkNotNull(invoker) {
            "No handler registered — call handle(::yourMethod) inside the buildCommandHandler block"
        }
        return CommandHandler { context, command -> fn(context, command) }
    }
}
