# 0081 - Content-addressed ponds

**Implemented, later revised** · First record: 2026-06-25 (UTC)

A [checksum proposal](https://github.com/jmacd/watertown/blob/2f14013a/docs/content-checksum-foundation.md) preceded the surviving design and was deleted by [`5e836080`][5e836080]. [`b77c956d`][b77c956d] persisted a commit spine and [`64f4371c`][64f4371c] introduced restore. [Incremental content trees](../0084-incremental-content-tree/README.md) replaced the full-fold cost model, not the entire object design.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [content-addressed-pond-design.md](content-addressed-pond-design.md) | [2026-06-25 · `5e836080`](https://github.com/jmacd/watertown/blob/5e8360808bb44599a2e098a65d3ef508de77d487/docs/content-addressed-pond-design.md) | [jmacd/watertown#94][pr94] on 2026-06-26 |

Related: [0065 Attesting and publishing pond data](../0065-attestation/README.md) · [0077 Remote redesign and operator cutover](../0077-remote-redesign/README.md)

Previous: [0080 End-to-end data path costs](../0080-data-path-costs/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0082 The browser data explorer](../0082-data-explorer/README.md)

[5e836080]: https://github.com/jmacd/watertown/commit/5e8360808bb44599a2e098a65d3ef508de77d487 "2026-06-25"
[b77c956d]: https://github.com/jmacd/watertown/commit/b77c956d28a4ae64d54801721035d30ceb5c5aa1 "2026-06-27"
[64f4371c]: https://github.com/jmacd/watertown/commit/64f4371c647ac0a097d0607ee139a5cce6446670 "2026-07-03"
[pr94]: https://github.com/jmacd/watertown/pull/94
