# 0104 - External programs as factories

**Implemented** · First record: 2026-10-04 (UTC)

[`860b4028`][860b4028] added the Linux execution path. [`71974301`][71974301] retired the bespoke billing factory; [`84c4801a`][84c4801a] added explicit host inputs. [The journal fixture](../../../testsuite/tests/744-exec-factory-hledger-journal.sh) shows how the general facility was used. This extends, rather than replaces, [executable factories](../0042-executable-factories/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [exec-factory-design.md](exec-factory-design.md) | [2026-10-04 · `80ad7138`](https://github.com/jmacd/watertown/blob/80ad71382bc6eca29c37556be1063263d842f45a/docs/exec-factory-design.md) | [jmacd/watertown#182][pr182] on 2026-10-08 |

Previous: [0103 Typed incremental queries](../0103-typed-queries/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0105 Building the documentation system](../0105-documentation-system/README.md)

[860b4028]: https://github.com/jmacd/watertown/commit/860b40282a378af57e162df65ab9ba85ea64af9d "2026-10-08"
[71974301]: https://github.com/jmacd/watertown/commit/7197430160a460dd26ba5b4e6552fbe1dd727b62 "2026-10-09"
[84c4801a]: https://github.com/jmacd/watertown/commit/84c4801a9c032039b6512daa8e97a8f0c16adbe5 "2026-10-30"
[pr182]: https://github.com/jmacd/watertown/pull/182
