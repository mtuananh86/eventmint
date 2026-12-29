package io.eventmint.es.aggregate.repository

/**
 * Aggregate persistence facade used by CQRS-ES command execution.
 *
 * Methods are synchronous and may perform blocking I/O. The framework intentionally does not
 * enforce dispatcher selection; callers should execute on an I/O-friendly thread pool when used
 * from coroutines.
 */
interface AggregateStore :
    AggregateCreator,
    AggregateLoader,
    AggregateAppender
