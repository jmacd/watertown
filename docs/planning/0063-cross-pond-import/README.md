# 0063 - Cross-pond imports

**Implemented, later revised** · First record: 2026-03-02 (UTC)

[`388beb53`][388beb53] introduced pond identity in records, [`9cdb5fca`][9cdb5fca] exercised import end to end and [`16fa2684`][16fa2684] added recursion. [`0102ebbf`][0102ebbf] and [`df4e791c`][df4e791c] addressed scoping and nested sites. The April field report shows why Noyo data mattered. Later [remote work](../0077-remote-redesign/README.md) and [grafts](../0097-logical-series/README.md) replaced the original machinery.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [design-cross-pond-import.md](design-cross-pond-import.md) | [2026-03-02 · `52650097`](https://github.com/jmacd/watertown/blob/526500979c8c834edd1d2e9ea1bf9ed5195b4218/docs/design-cross-pond-import.md) | [jmacd/watertown#54][pr54] on 2026-03-02 |
| [cross-pond-import-status.md](cross-pond-import-status.md) | [2026-03-21 · `e924b6d5`](https://github.com/jmacd/watertown/blob/e924b6d52c67318c9d0c1644d7273a0c58828d98/docs/cross-pond-import-status.md) | [jmacd/watertown#56][pr56] on 2026-03-23 |
| [cross-pond-success-apr8.md](cross-pond-success-apr8.md) | [2026-04-09 · `3dad059c`](https://github.com/jmacd/watertown/blob/3dad059c94de50ba9f65fa703dd4c666571e633b/cross-pond-success-apr8.md) | [jmacd/watertown#61][pr61] on 2026-04-10 |

Related: [0036 A single file identity](../0036-file-identity/README.md) · [0057 HydroVu archive and resume](../0057-hydrovu-archive/README.md) · [0060 Host files and factory overlays](../0060-hostmount/README.md) · [0091 Previewing a remote pond](../0091-remote-preview/README.md)

Previous: [0062 Partition-cloning CLI](../0062-partition-cloning/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0064 Collecting system journals](../0064-journal-ingest/README.md)

[388beb53]: https://github.com/jmacd/watertown/commit/388beb53dec9c4f345cd45fa1a22d1b51ace28f9 "2026-03-17"
[9cdb5fca]: https://github.com/jmacd/watertown/commit/9cdb5fca2d701f5428b555a0effe5955a81b38ee "2026-03-19"
[16fa2684]: https://github.com/jmacd/watertown/commit/16fa2684372f125aff270ef6bff709e6dad1e6d8 "2026-03-21"
[0102ebbf]: https://github.com/jmacd/watertown/commit/0102ebbf619dc892ac05b5976d5001c6ad5cfb64 "2026-03-29"
[df4e791c]: https://github.com/jmacd/watertown/commit/df4e791cf6ddfc1e6b8aa45fdf1ba6031cdd8fd2 "2026-03-30"
[pr54]: https://github.com/jmacd/watertown/pull/54
[pr56]: https://github.com/jmacd/watertown/pull/56
[pr61]: https://github.com/jmacd/watertown/pull/61
