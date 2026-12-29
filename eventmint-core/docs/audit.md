# Audit

Audit facts record history that does not change aggregate state. They are not domain events: they have no event-log position, they do not fold, they do not change stream version, and projectors never read them.

The type stack mirrors events, minus log position:

| Type | Role |
|---|---|
| `Audit` | In-memory payload plus `occurredAt` |
| `EncodedAudit` | Encoded write model, including `AuditId` and JSON `payload` / `metadata` |
| `PersistedAudit` / `AuditRecord` | Durable row |
| `AuditCursor` | Store-owned page token |

`payload` and `metadata` are JSON text. Empty metadata is `{}`.

`AuditStore<C, Q>` writes encoded audits and reads them as `Page<AuditRecord, C>`. `C` is the cursor family and `Q` is the query family. `write` accepts `EncodedAudit`. Stream identity is not a write parameter. A core store uses `DefaultAuditQuery` (`contextId`, `type`, `limit`). `AuditPage<C>` is a typealias for that page.

`after = null` starts at the beginning of the query. `Page.items` are the rows. `nextCursor = null` means the query is exhausted. See [Page](page.md).

`occurredAt` is stored for display. It is not the page key. EventMint event positions are `Long`. Audit pages still use `AuditCursor`, not a `Long` alias. The default Postgres cursor family is `AuditIdCursor`, which pages by `audit_id`. UUID page order is stable and is not chronological. Current writers use `UUID.randomUUID()`.

Core audit types stay stream-unaware. Postgres maps `EncodedAudit` to `PostgresNewAudit` with `toPostgresNewAudit`. Extra write columns `streamId` and `createdBy` live on that adapter row. Page filters for stream identity stay on `PostgresAuditQuery`.

Each store owns one cursor family. A foreign cursor fails fast.
