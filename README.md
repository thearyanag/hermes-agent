# Windows watcher lifecycle test

Fork-only diagnostic for NousResearch/hermes-agent#174433 at `0d1146454c1f`. Uses synthetic profiles and the Hermes test environment on Windows Server 2025.

Each job first closes the last writable store while SQLite is preparing a real watcher SELECT, 12 times in the first full-text probe and 12 times on a borrowed room reader. A SQLite authorizer holds the SELECT until the store has closed. The test checks successful reads, reader close order and reopening. It leaves connection ownership and locking to Hermes.

For the next 120 seconds, six profiles change titles while the watcher checks revisions, fingerprints and rooms. A seventh cycles its writable owner under fresh-reader load. Cold reads deliberately bypass the file timestamp cache to exercise schema preparation. This is an accelerated component test.

| Variant | Stress phase only |
| --- | --- |
| stock | Unmodified calls |
| no-fts | Skip the read-only holder's initial FTS availability probes |
| no-cache | Turn off prepared statement caching on new holder connections |

The two controls apply in memory and isolate hypotheses. Neither is a proposed product change. Compare completed operations, integrity results and Windows application errors. An assertion failure, deadline or setup failure alone does not count as a native crash. Private diagnostics, including any runner-generated minidump, are encrypted before upload.

## Earlier shutdown timing

The separate checkout workflow pauses the watcher before it borrows a connection. Four trials close and reopen a profile at that point. Four controls keep the owner open. It records the first room lookup, subsequent retries with a fresh service, and a final check with the signature cache cleared. It compares the reported revision with a pinned upstream revision. The trace records handled exceptions, so inspect the trial events even when CI succeeds.
