package io.eventmint.domain.aggregate

/**
 * DDD marker for an aggregate root: the consistency boundary and domain state object.
 *
 * This type is persistence-agnostic. Event sourcing materializes a root inside
 * [io.eventmint.es.aggregate.Aggregate]; state-based apps can persist the root through
 * their own repositories without that envelope.
 */
interface AggregateRoot
