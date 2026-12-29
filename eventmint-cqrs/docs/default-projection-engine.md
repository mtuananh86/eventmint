# Default projection engine

`DefaultProjectionEngine` pages one `CheckpointedEventSource`, applies the projector selector, calls `project`, and saves the checkpoint.

Run methods:

- `replay()` resumes from the stored checkpoint and catches up to the tail snapshotted at the start
- `rebuild()` rewinds the checkpoint and re-reads history
- `liveSync()` waits for `CheckpointNotifier` hints or `pollInterval`, then drains to the current tail

`replay()` and `rebuild()` return after catch-up. Start `liveSync()` separately when the process should keep following the log.

One engine instance is one active run. Do not call run methods concurrently on the same instance.
