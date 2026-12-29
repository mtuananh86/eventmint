# Design principles

- Load full history in version 1. Keep `AggregateLoadStrategy` so snapshot loading can be added later.
- Increase stream version by the number of domain events.
- Dispatch after persist. Do not retry a committed write as a failed persist.
- Keep audits out of the event log.
