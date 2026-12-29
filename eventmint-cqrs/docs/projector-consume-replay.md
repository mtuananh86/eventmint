# Projector consume and replay

A delivery is replay when its position is at or under `maxProcessedPosition`.

Handlers that must be idempotent use `ProjectedEvent.replay` and `ProjectedEvent.position`.

Rebuild rewinds `lastProcessedPosition` and keeps `maxProcessedPosition`, so historical deliveries stay labelled replay.
