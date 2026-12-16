# 0059 - Lazy chart loading

**Implemented** · First record: 2026-02-15 (UTC)

[`0d737f82`][0d737f82] tied chart resolution to temporal partitions. The [browser chart code](../../../crates/sitegen/assets/chart.js) still selects the data needed for the visible interval. [The explorer](../0082-data-explorer/README.md) subsequently adopted on-demand loading.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [lazy-loading-and-resolution-picker.md](lazy-loading-and-resolution-picker.md) | [2026-02-15 · `cec7cb8a`](https://github.com/jmacd/watertown/blob/cec7cb8a3380cf62e052ce9f0028abd95be72294/docs/lazy-loading-and-resolution-picker.md) | [jmacd/watertown#51][pr51] on 2026-02-15 |

Related: [0056 Sitegen and the Caspar site](../0056-sitegen/README.md)

Previous: [0058 URL-based copy](../0058-copy-urls/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0060 Host files and factory overlays](../0060-hostmount/README.md)

[0d737f82]: https://github.com/jmacd/watertown/commit/0d737f820fe254d2e8db896110415742fed73dfb "2026-02-15"
[pr51]: https://github.com/jmacd/watertown/pull/51
