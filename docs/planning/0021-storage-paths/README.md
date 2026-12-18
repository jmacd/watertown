# 0021 - The two storage paths

**Partial** · First record: 2025-07-30 (UTC)

The async-trait note was an initial diagnosis. Its companion traced the failing file reads to parallel memory and persistence paths. [`4dba5b6f`][4dba5b6f] changed both memory persistence and node handling; [backend conformance](../0101-tinyfs-review/README.md) remained an issue the following year.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [tinyfs-architecture-violation-diagnosis.md](tinyfs-architecture-violation-diagnosis.md) | [2025-07-30 · `96627403`](https://github.com/jmacd/watertown/blob/96627403859e9d741dd5813d1b34fe21dd70c834/memory-bank/tinyfs-architecture-violation-diagnosis.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [tinyfs-async-trait-compilation-issue.md](tinyfs-async-trait-compilation-issue.md) | [2025-07-30 · `96627403`](https://github.com/jmacd/watertown/blob/96627403859e9d741dd5813d1b34fe21dd70c834/memory-bank/tinyfs-async-trait-compilation-issue.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0004 June architecture cleanup](../0004-cleanup-jun-2025/README.md) · [0025 Steward and the transaction guard](../0025-transaction-guard/README.md)

Previous: [0020 Dynamic files](../0020-dynamic-files/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0022 Streaming copy and the writer contract](../0022-streaming-copy/README.md)

[4dba5b6f]: https://github.com/jmacd/watertown/commit/4dba5b6f46011a7e17a46bbb79317eb7da3bc7c6 "2025-08-07"
[pr11]: https://github.com/jmacd/watertown/pull/11
