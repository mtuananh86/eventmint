package io.eventmint.cqrs.command

/**
 * Marker interface for all commands.
 *
 * Commands represent an intention to change state. They are named in the imperative
 * (e.g. `CreateOrder`, `ShipOrder`) and carry the data required to perform the action.
 */
interface Command

/** Command that creates a new aggregate instance (stream). */
interface CreateCommand : Command

/** Command that mutates an existing aggregate. */
interface UpdateCommand : Command
