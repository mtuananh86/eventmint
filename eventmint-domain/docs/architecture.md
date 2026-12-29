# eventmint-domain architecture

Domain types do not persist events. They describe aggregate identity, state, and mutation rules.

`eventmint-es` adds the event-sourced envelope. `eventmint-cqrs-es` adds the buffered handler scope.
