# Page

`Page<T, C>` is the generic cursor page in `io.eventmint.core.page`.

- `items` is the page payload
- `nextCursor` is the exclusive cursor for the next page
- `nextCursor = null` means the query is exhausted
- `after = null` starts at the beginning of the query

`pageFromLookahead` builds a page from a fetch of `limit + 1` rows. The extra row decides `nextCursor`. `limit` must be greater than 0.

Core owns this contract only. Cursor families stay on the store: `AuditCursor` for audits, `Long` for EventMint stream history. See [Audit](audit.md).
