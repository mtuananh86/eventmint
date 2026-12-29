package io.eventmint.cqrs.command

import io.eventmint.cqrs.exception.CQRSException
import kotlin.reflect.KClass

open class CommandException(
    message: String,
    cause: Throwable? = null,
) : CQRSException(message, cause)

class CommandHandlerNotFoundException(
    commandClass: KClass<*>,
) : CommandException("No handler registered for command '${commandClass.simpleName}'")

/**
 * Thrown when the same [commandClass] is registered twice on one [CommandBus].
 *
 * @param registrationOwner Optional label for the registration target.
 */
class DuplicateCommandRegistrationException(
    val commandClass: KClass<*>,
    val registrationOwner: String? = null,
) : CommandException(
        buildString {
            append("Duplicate command registration: '").append(commandClass.simpleName).append('\'')
            if (registrationOwner != null) {
                append(" (").append(registrationOwner).append(')')
            }
        },
    )
