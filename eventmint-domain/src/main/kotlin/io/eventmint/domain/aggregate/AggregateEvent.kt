package io.eventmint.domain.aggregate

import io.eventmint.core.event.Event

/**
 * Domain event belonging to an aggregate write model.
 *
 * Event-sourced persistence (`eventmint-es`) appends these to a stream;
 * other persistence styles may publish or ignore them as needed.
 */
interface AggregateEvent : Event
