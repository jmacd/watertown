# 0004 - June architecture cleanup

**Implemented** · First record: 2025-06-22 (UTC)

The clean-architecture plan revision in [`72088739`][72088739] and the changes in [`8ca47b3f`][8ca47b3f] and [`13e9b839`][13e9b839] separated filesystem handles from backend state. The on-demand design replaced the derived-file manager. [Later diagnostics](../0021-storage-paths/README.md) show why the completion claim needs a date.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [architecture-cleanup-session-june22.md](architecture-cleanup-session-june22.md) | [2025-06-22 · `bd8ca353`](https://github.com/jmacd/watertown/blob/bd8ca35318de886a80f412a27451288482ff4136/memory-bank/architecture-cleanup-session-june22.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [tinyfs_clean_architecture_plan.md](tinyfs_clean_architecture_plan.md) | [2025-06-22 · `72088739`](https://github.com/jmacd/watertown/blob/720887398e8b78b09e3687343c03cecbd10e821f/crates/docs/tinyfs_clean_architecture_plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Previous: [0003 TinyFS layers and virtual directories](../0003-tinyfs-layers/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0005 Reusing Delta table state](../0005-delta-table-reuse/README.md)

[72088739]: https://github.com/jmacd/watertown/commit/720887398e8b78b09e3687343c03cecbd10e821f "2025-06-22"
[8ca47b3f]: https://github.com/jmacd/watertown/commit/8ca47b3f08ac3b4af14a8484fb0a74bb25b7f05c "2025-06-23"
[13e9b839]: https://github.com/jmacd/watertown/commit/13e9b839499883028bcd99bcc1c6326aee547001 "2025-06-24"
[pr10]: https://github.com/jmacd/watertown/pull/10
