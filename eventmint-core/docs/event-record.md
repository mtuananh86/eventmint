# Event records and positions

Durable logs order events with a commit-ordered `Long` position.

- Writers allocate positions under a log lock so a reader paging with `position > cursor` cannot skip a later-committing row.
- `EventRecord.position` is that `Long`.
- Projector checkpoints store `Long` resume and replay watermarks.

There is no separate position type. The log family is identified by the store that owns the sequence.
