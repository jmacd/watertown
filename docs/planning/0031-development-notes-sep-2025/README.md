# 0031 - September development and debugging notes

**Record** · First record: 2025-09-12 (UTC)

A cluster of startup, component and troubleshooting guides accompanied the temporal-filter investigation ([`8e45301c`][8e45301c], [`e0c9740b`][e0c9740b]). The system-patterns note continued through the provider work. These are historical development practices, not current instructions; see [the architecture guide](../../manual/guides/architecture.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [ai-quick-start.md](ai-quick-start.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/ai-quick-start.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [complexity-management-guide.md](complexity-management-guide.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/complexity-management-guide.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [component-relationships.md](component-relationships.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/component-relationships.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [session-startup-instructions.md](session-startup-instructions.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/session-startup-instructions.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [troubleshooting-guide.md](troubleshooting-guide.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/troubleshooting-guide.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [large-output-debugging.md](large-output-debugging.md) | [2025-09-13 · `e0c9740b`](https://github.com/jmacd/watertown/blob/e0c9740be6e04c4c8b655ec38b0a69d595c61823/crates/docs/large-output-debugging.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [watertown-system-patterns.md](watertown-system-patterns.md) | [2025-09-30 · `e0ea8fd2`](https://github.com/jmacd/watertown/blob/e0ea8fd2f77b30e37fb8e9fac77784d27cb3304d/docs/duckpond-system-patterns.md) | [jmacd/watertown#13][pr13] on 2025-10-03 |

Related: [0034 Logging migration](../0034-logging-migration/README.md)

Previous: [0030 Time overlap detection and manual bounds](../0030-temporal-overrides/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0032 Partition-aware metadata lookup](../0032-partition-pruning/README.md)

[8e45301c]: https://github.com/jmacd/watertown/commit/8e45301c7276edd80d9e923cbad857b5b5c2c889 "2025-09-12"
[e0c9740b]: https://github.com/jmacd/watertown/commit/e0c9740be6e04c4c8b655ec38b0a69d595c61823 "2025-09-13"
[pr11]: https://github.com/jmacd/watertown/pull/11
[pr13]: https://github.com/jmacd/watertown/pull/13
