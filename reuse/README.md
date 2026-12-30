# Read-only watcher experiment

The workflow applies a diagnostic patch to upstream 633a2d9bc0 on an ephemeral Windows runner. It changes session revision and fingerprint reads only. The candidate can borrow an **already idle** read-only connection from the target's active WAL pool. The pool keeps ownership. A missing owner, empty pool, changed file identity, active snapshot or non-WAL database uses the ordinary fresh reader. The watcher does not start a writer.

The cleanup comparison also models keeping a separate handle across ticks, and checks whether this conflicts with profile release, an administrative sweep or unserving a profile. Synthetic reads and writes exercise snapshot visibility, notifications, close ordering, exception handling, checkpointing, replacement and concurrent activity.

The paired benchmark alternates the ordinary fresh-reader path and the candidate in random order on the same six warmed stores. It compares the revision signatures and exact changed session IDs, ignoring incrementing sequence and broadcast IDs. The timer covers signature and change computation only. The second pass disables statement caching on the holder connections. These samples measure warm-pool behavior, not gateway reliability or the cause of any crash.

Pressure check: with seven of eight reader slots occupied, the watcher should leave the last idle connection for a foreground request. It checks usage before and after borrowing. This is a best-effort admission check, not a dedicated reserved slot or a latency guarantee. File validation includes the holder’s application ID check for in-place replacements.
