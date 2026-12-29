# Event store

`EventStore` lives in `io.eventmint.es.event.repository`.

`EventStore` methods:

- `loadStream` / `loadEvents` / `loadEventsPage` / `loadEventsAfterPosition`
- `append` with expected version
- `createStream`

`loadEventsPage` returns one page of stream rows after an exclusive `Long` cursor. `after = null` starts at the beginning. `nextCursor = null` means the stream is exhausted. Current-state load folds those pages and does not keep the replayed rows on `Aggregate`. `loadEvents` still materializes the full stream.

`append` compare-and-sets `streams.version` and increases it by the event count.
