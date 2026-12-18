# 0096 - Named storage profiles

**Implemented** · First record: 2026-08-05 (UTC)

[`583683e8`][583683e8] made remote attachments reference a MinIO profile; [`3199448c`][3199448c] added Azure. This complements [resource limits](../0095-rate-limits/README.md) and realizes part of the earlier [credentials study](../0066-credentials/README.md). It does not implement the proposed signing infrastructure.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [storage-profile-design.md](storage-profile-design.md) | [2026-08-05 · `7b90a024`](https://github.com/jmacd/watertown/blob/7b90a0246ce374b62214bdd8f3e6981f9630eb6d/docs/storage-profile-design.md) | [jmacd/watertown#130][pr130] on 2026-08-05 |

Previous: [0095 Remote resource limits](../0095-rate-limits/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0097 Logical series identity and packs](../0097-logical-series/README.md)

[583683e8]: https://github.com/jmacd/watertown/commit/583683e8af622a57fdc8ea1eeb03bd8e81482958 "2026-08-05"
[3199448c]: https://github.com/jmacd/watertown/commit/3199448c7cefccf7e22bee1d81efcdb4019038ec "2026-08-06"
[pr130]: https://github.com/jmacd/watertown/pull/130
