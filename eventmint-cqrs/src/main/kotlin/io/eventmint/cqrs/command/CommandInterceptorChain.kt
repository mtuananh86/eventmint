package io.eventmint.cqrs.command

/**
 * Runs [globalInterceptors] (outer) then [perCommandInterceptors] (inner), then [terminal].
 *
 * Generic helper for any command pipeline that mirrors the default [CommandBus] from [buildCommandBus]:
 * globals wrap the per-command shell, which wraps the terminal handler.
 *
 * When both interceptor lists are empty, [terminal] is invoked directly.
 *
 * ## Contract enforcement
 *
 * Each interceptor must call [CommandInterceptor.intercept]'s `next` parameter exactly once
 * for normal continuation, or throw to abort.
 * If any interceptor returns normally without calling `next`, this function detects the
 * violation and throws [IllegalStateException].
 * See [CommandInterceptor] for the full interceptor contract.
 */
suspend fun runInterceptorChain(
    globalInterceptors: List<CommandInterceptor>,
    perCommandInterceptors: List<CommandInterceptor>,
    context: CommandContext,
    command: Command,
    terminal: suspend (CommandContext, Command) -> Unit,
) {
    if (globalInterceptors.isEmpty() && perCommandInterceptors.isEmpty()) {
        terminal(context, command)
        return
    }
    var terminalInvoked = false
    val guardedTerminal: suspend (CommandContext, Command) -> Unit = { ctx, cmd ->
        terminalInvoked = true
        terminal(ctx, cmd)
    }
    val perCommandPipeline =
        perCommandInterceptors.foldRight(guardedTerminal) { interceptor, next ->
            { ctx, cmd -> interceptor.intercept(ctx, cmd, next) }
        }
    val chain =
        globalInterceptors.foldRight(perCommandPipeline) { interceptor, next ->
            { ctx, cmd -> interceptor.intercept(ctx, cmd, next) }
        }
    chain(context, command)
    check(terminalInvoked) {
        "command interceptor chain completed without invoking the terminal handler — " +
            "an interceptor returned normally without calling next(context, command); " +
            "interceptors must call next to continue or throw to abort"
    }
}
