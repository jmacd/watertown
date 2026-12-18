# Watertown retrospective: one empty message, several different answers

Written after [jmacd/watertown#232](https://github.com/jmacd/watertown/pull/232), which merged as `ad9f75e3`; code links are pinned to that commit. Part 1 explains what happened. Part 2 inventories the debt and names the sites to change. Part 3 orders the repairs.

## Where we stand

The station used to stop ingesting when a device sent a valid message with no measurements. Watertown now saves that message, advances to the next one, and leaves the metric rows unchanged.

| Repair | Where it landed |
|---|---|
| Compare cached results with a fresh read of the original bytes. Use the same query settings in both paths and report malformed metadata. | Steps 0–2 are on `main`; see [jmacd/watertown#234](https://github.com/jmacd/watertown/pull/234). |
| Let the format decide which records contribute rows, identify individual records even when version numbers repeat, and tie derived cache keys to the reader's output. | Steps 3–5 are on `main`: [jmacd/watertown#235](https://github.com/jmacd/watertown/pull/235) and [jmacd/watertown#236](https://github.com/jmacd/watertown/pull/236). |
| Point a wildcard configuration at the correct factory and separate source selection, query planning, and directory handling. | Step 6 merged in [jmacd/watertown#237](https://github.com/jmacd/watertown/pull/237). All numbered repairs are now on `main`. |

**The incident repair plan is complete.** The sections below preserve the diagnosis and the original acceptance criteria. The later storage and transaction cleanup, including all seven module splits, merged in [jmacd/watertown#238](https://github.com/jmacd/watertown/pull/238). Deployment-script coverage merged in [jmacd/caspar.water#84](https://github.com/jmacd/caspar.water/pull/84). For the remaining migration and deployment work, use the [debt ledger status](debt-ledger.md#where-we-stand).

## Summary

- **The stall fix was small.** [`850d9863`](https://github.com/jmacd/watertown/commit/850d9863) archived the zero-point envelope, advanced the offset, and recorded a proof that the envelope holds no points, in 347 inserted lines. The PR finished at +4,273/−1,153 lines across 31 files because it also kept metric rollups warm across such envelopes. The later review findings and both CI failures came from that optimization: the proof's encoding and the machinery that uses the proof to skip work.
- **The optimization had to agree with a rule that had many owners.** At the incident revision, Watertown decided "what rows does this version contribute?" in 19 places across 6 files ([D1](#d1-one-rule-nineteen-copies)). Each review round fixed the copy it found, and the next round found another.
- **Related debt made each round slower and riskier:** version metadata stored as strings, decode failures that read as "absent", reads that address records by version number, hand-versioned cache keys, DataFusion sessions built outside the production configuration, look-alike factories, and very large files.
- **The repair is a sequence of focused changes, each shippable alone:** a cold-versus-warm differential harness, one session builder, typed version metadata, a contribution rule owned by each format, record identity in reads, and one resolved read plan per site that also defines cache identity.
- **After the merge, the OTLP chunk merge exhausted site-staging's memory pool.** It gave every chunk its own plan input, and the tests used a few chunks and an unlimited pool. [jmacd/watertown#233](https://github.com/jmacd/watertown/pull/233) merges shared timestamps with a plan of constant width ([details](#after-the-merge-a-plan-as-wide-as-the-history)).

## Part 1: What happened

### What failed, and what the evidence establishes

The station incident was an **ingest stall**. A valid OTLP metrics envelope contained no points, so there was no event timestamp to index. Ingest rejected it and stopped advancing the offset; later readings in the source log waited behind it. The desired behavior fits in one sentence: **save the bytes, advance the offset, and leave the metric rows alone**. Ingest must make progress even if the device never sends another reading.

| Evidence | What it showed |
|---|---|
| Earlier review | Write `flow=1` at time T, an empty envelope, then `flow=2` at T in the same file. The whole-file reader returned one value, `2`; pivoting the two timed runs separately could produce a sum of `3`. An empty envelope changed the answer merely by introducing a storage boundary. |
| Later review | Two distinct derived files can run the same SQL over the same upstream data. A fresh count includes both. A warm rollup could see the same recipe and upstream identifiers and reuse the count for just one. Here the bytes stayed the same but the answer **should** change. |
| Recovery review | An indexed gauge leaf stored its column names as a JSON array. Capsule export preserved the array, but import expected every attribute value to be a string. A backup could be produced successfully and fail on restore. The finding came from reviewing the restore path. |
| Two required CI failures | [The first](https://github.com/jmacd/watertown/actions/runs/46813540114/job/143229432662) came from a new test, `captured_reductions_apply_the_same_parquet_cast_as_sql_patterns`: combining captured Parquet inputs reached a DataFusion session without the TinyFS object store (`No suitable object store found for tinyfs:///…`; see [D7](#d7-sessions-built-outside-the-production-configuration)). [The second](https://github.com/jmacd/watertown/actions/runs/46819759710/job/143250260844) was a mistake in a new test: it passed a wildcard to the exact-source `temporal-reduce-series` factory. The correction kept the wildcard and the expected count of two, and used the glob-capable factory (see [D8](#d8-look-alike-factories)). |

Only the stall happened in production. The reviews identified reachable wrong answers and a recovery failure, and CI caught one product bug and one invalid fixture.

### How the PR grew

The first commit fixed the stall. Each later commit added machinery for the optimization, and review or CI then found a disagreement inside that machinery.

| Commit | Mechanism added | What review or CI found next | Fixed in |
|---|---|---|---|
| [`850d9863`](https://github.com/jmacd/watertown/commit/850d9863) | Zero-point proof stored as an exact JSON attribute | Byte comparison made JSON key order significant | [`6a81a0c5`](https://github.com/jmacd/watertown/commit/6a81a0c5), which compares meaning |
| [`eaa76acf`](https://github.com/jmacd/watertown/commit/eaa76acf) | Byte runs split at undated envelopes | Pivoting the runs separately summed to 3 where the whole-file read gave 2 | [`5bdc3ae2`](https://github.com/jmacd/watertown/commit/5bdc3ae2), which pivots per file |
| [`5bdc3ae2`](https://github.com/jmacd/watertown/commit/5bdc3ae2) | `ROW_RECIPE` cache salt; `captured_sites` membership | Captured-membership findings; four commits edited the salt, which ended at `v4` | [`376e929b`](https://github.com/jmacd/watertown/commit/376e929b), [`6b6dbc6d`](https://github.com/jmacd/watertown/commit/6b6dbc6d), [`6a81a0c5`](https://github.com/jmacd/watertown/commit/6a81a0c5) |
| [`376e929b`](https://github.com/jmacd/watertown/commit/376e929b) | `partition:v` cache key; captured reader eligibility and link following | A dangling link blocked other sites; `file://` Parquet inputs dropped out; the commit's captured-Parquet test produced CI failure 1 | [`6a81a0c5`](https://github.com/jmacd/watertown/commit/6a81a0c5) |
| [`6b6dbc6d`](https://github.com/jmacd/watertown/commit/6b6dbc6d) | Array-valued `gauge_columns` attribute; `version_reader` reading by version number | Capsule import rejected the array; a repeated version number read another record's bytes | [`00720d11`](https://github.com/jmacd/watertown/commit/00720d11), [`6a81a0c5`](https://github.com/jmacd/watertown/commit/6a81a0c5) |
| [`6a81a0c5`](https://github.com/jmacd/watertown/commit/6a81a0c5) | `ambiguous_versions`, `requires_series_reader`, `read_source` | Its repeated-version test passed a wildcard to the exact-source factory (CI failure 2) | [`c2ca1401`](https://github.com/jmacd/watertown/commit/c2ca1401) |

### Why review kept finding more

- **The rule had no owner.** Schema discovery, execution, freshness, lineage, and sidecar caching each decide for themselves what a version contributes. A change to the rule has to reach all 19 sites, and the reminders are comments ([D10](#d10-comments-that-keep-copies-in-step)). Each round found a site the previous change had missed.
- **A missing timestamp had several meanings.** A verified empty envelope affects no metric bucket. An old file without trustworthy time metadata may contain readings anywhere. A real point missing its required timestamp is an input error. Only the first case justifies skipping work, and only for the OTLP metric reader: a raw JSON reader still sees the envelope.
- **Identifying stored bytes is different from identifying contributions to a query.** Two links to one file in a capture count once. Two distinct derived files over the same bytes count twice. Two live records can share a version number. A content hash settles the first case; the other two need membership and record identity. The cache's account of its inputs must match what execution actually reads.
- **Most failures lived between components or between two reads.** Parsing an empty envelope, building a fresh aggregate, and exporting a capsule each succeed in isolation. The failures appeared after splitting a stream, adding a source to a warm cache, rotating a file, or reopening an export. Each round repaired the latest example and left the next reviewer to rediscover the class. A fixture that named the wrong factory compiled cleanly and surfaced only when CI ran it.

### After the merge: a plan as wide as the history

Image `0.313.232` stopped `pond@site-staging` while exporting `/sources/water/analysis/drawdown-by-month`, with `Resources exhausted … FinalHashAggregateStream … fair(pool_size: 1024.0 MB)`, and the site's monitors went stale. #232 merged an OTLP file's chunks wherever their time ranges overlapped, through one `ListingTable` per chunk, a union, and a `last_value` aggregate. A chunk without a recorded range counted as spanning all time, so each file of legacy chunks became one group. site-staging has 11 files of 66 to 650 hourly chunks; the unions fed about 3,000 aggregate partitions, and the production `FairSpillPool` gave each spillable aggregate under 1 MB. The data needed no merge: of 3,171 sidecars, 520 overlap an earlier chunk's range, and every timestamp appears in exactly one chunk of its file.

The fix in [jmacd/watertown#233](https://github.com/jmacd/watertown/pull/233) finds shared timestamps from footer statistics and, where ranges overlap, the timestamp column. It merges those rows in Rust and returns a plan of at most two scans and one batch, so the width stays constant as chunks accumulate. Its tests assert the physical plan's width as well as its rows.

Two gaps let it through. The tests used a few chunks and bare sessions with an unlimited pool ([D7](#d7-sessions-built-outside-the-production-configuration)), so the production limit applied only in production. The tests also checked rows alone, and the plan's shape at production scale went unexamined. Harness scenario 8 covers both.

## Part 2: Debt inventory

Each entry states what is true at `ad9f75e3`, what it cost in jmacd/watertown#232, and the step in [Part 3](#part-3-repair-plan) that resolves it. Checklists name the sites to change.

### D1. One rule, nineteen copies

Generic provider code decides, version by version, what an input contributes: skip a proven-empty version, keep a version whose point-time range overlaps the query, and read everything when a proof is missing or a version number repeats. Fifteen functions and four helpers in six files apply that rule, each for its own consumer.

**Cost in #232:** the key-order, pivot-sum, captured-membership, and record-substitution findings were each one site disagreeing with another. **Resolved by:** Steps 3 and 5.

`provider_api.rs`
- [x] [`create_cached_table_from_url`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L498), decision at L510
- [x] [`cache_listed_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L744), decisions at L757 and L769; reads by version number at L793
- [x] [`create_provider_for_nodes_bounded`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L879), decision at L918
- [x] [`event_time_axis_for_url`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L983), decision at L1038
- [x] [`query_lineage_for_nodes`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1193), decisions at L1260–1275
- [x] helper [`retain_file_query_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1306): Step 5 applies current-revision selection when listing both cached and uncached version files.

`format_cache.rs`
- [x] [`sidecar_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L69), decision at L78
- [x] [`listing_table_from_cache_bounded`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L216), decisions at L259 and L277–278
- [x] helpers [`version_event_time_range`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L173), [`retains_otel_chunk`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L190), and [`requires_series_reader`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L330)

`factory/temporal_reduce/mod.rs`
- [x] [`captured_sites`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L405): Step 5 reports a matched file of the wrong type against its capture instead of silently skipping it.
- [x] [`try_partial_aggregate_provider`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L1173), decision at L1425
- [x] [`discover_sources`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L2467), decisions at L2490 and L2516
- [x] [`schema_representative`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4172), decision at L4193
- [x] [`source_range`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4206), decision at L4210

Elsewhere
- [x] [`build_format_provider_table`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L991) in `factory/sql_derived/mod.rs`, decision at L1067
- [x] [`open_pond_url_bounded`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/lib.rs#L518) in `lib.rs`, decision at L537
- [x] [`bounded_series_batch`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L418) in `format/oteljson/mod.rs`, decisions at L425–459; this logic belongs to the format and moves behind the hook in Step 3

### D2. Format knowledge in generic code

[`FormatProvider`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/mod.rs#L52) exposes `name`, `event_time_axis`, `open_stream`, and `infer_schema`. Contribution decisions live in the generic modules, which reach into OTLP directly. Production code makes 19 `oteljson::` calls (`provider_api.rs` 8, `format_cache.rs` 5, `temporal_reduce/mod.rs` 6) and compares the scheme with `"oteljson"` 13 times outside the registry (`lib.rs` 4, `provider_api.rs` 3, `temporal_reduce/mod.rs` 3, `format_cache.rs` 2, `timeseries_pivot/mod.rs` 1). The OTLP predicates check the scheme again inside ([`known_empty_version`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L81), [`ambiguous_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L108), [`known_empty_series`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L119)).

**Cost in #232:** every OTLP rule change touched generic code in several files. A second format that needs the same decisions would add a copy at every site. **Resolved by:** Step 3.

### D3. Version metadata is untyped strings

- `FileVersionInfo.extended_metadata` is `Option<HashMap<String, String>>`. Logical attributes are a JSON string under the key `"extended_attributes"`, and [`ExtendedAttributes`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/schema.rs#L19) decodes that JSON into a `HashMap<String, String>`.
- Writers take raw bytes: [`set_exact_logical_attributes(Vec<u8>)`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tinyfs/src/arrow/parquet.rs#L461) and its [in-memory counterpart](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tinyfs/src/memory/file.rs#L362). The exact writer accepts any canonical JSON, while the string-map reader accepts only string values. #232 [wrote an array](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L45-L51) for `gauge_columns`; export kept it, and import rejected it. [`00720d11`](https://github.com/jmacd/watertown/commit/00720d11) passes series attributes through as bytes on import, while non-series entries still decode through the string map ([`content_pull.rs:4234`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_pull.rs#L4234)). Two paths now hold two rules for what an attribute value may be.
- Meaning lives in absent keys plus string comparison. A version is "verified empty" when it is an OTLP `FilePhysicalSeries`, both event-time keys are absent, and its attributes equal [`NO_POINTS_ATTRIBUTES`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L37-L38) exactly or decode to the same two values ([`known_empty_version`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L81-L104)). Absent keys alone mean "legacy, unknown". The decoder carries guards for string-typed input: it [requires a leading `{`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L97-L99) because struct decoding also accepts positional arrays.
- Eleven production files read or write these keys by name: [`cmd/src/commands/describe.rs:489`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/cmd/src/commands/describe.rs#L489), [`hydrovu/src/lib.rs:495`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/hydrovu/src/lib.rs#L495), [`factory/materialize_series/mod.rs:206`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/materialize_series/mod.rs#L206), [`format_cache.rs:164`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L164), [`format/jsonlogs/legacy_bounds.rs:67`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/jsonlogs/legacy_bounds.rs#L67), [`format/oteljson/mod.rs:76`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L76), [`provider_api.rs:1052`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1052), [`provider/src/testing.rs:209`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/testing.rs#L209), [`tinyfs/src/memory/file.rs:462`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tinyfs/src/memory/file.rs#L462), [`tlogfs/src/persistence.rs:347`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L347), and [`tlogfs/src/schema.rs:533`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/schema.rs#L533).

**Cost in #232:** the capsule finding, the key-order finding, and a capsule helper that substituted `"Timestamp"` for an unreadable timestamp column (removed in `00720d11`). **Resolved by:** Step 2.

### D4. Decode failures read as absent

At the incident revision each site below treated a malformed value as absent. The
repair decodes version fields when listing or opening each record; consumers get
typed values and never have to guess whether a parse failed.

Read path
- [x] [`format/oteljson/mod.rs:77`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L77) and [`:467`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L467)
- [x] [`format_cache.rs:168`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L167-L169), `metadata_number`, which read the event-time keys behind `version_max_event_time`
- [x] [`provider_api.rs:1272`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1272)
- [x] [`format/jsonlogs/legacy_bounds.rs:65`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/jsonlogs/legacy_bounds.rs#L65)
- [x] [`tlogfs/src/schema.rs:807`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/schema.rs#L804-L808), `OplogEntry::get_extended_attributes`
- [x] [`tlogfs/src/persistence.rs:5551`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L5548-L5572), the timestamp-column conflict check in `apply_exact_logical_attributes`. An unrelated array-valued attribute no longer hides a conflicting timestamp column.

Other readers of version metadata
- [x] `pond describe`: [`cmd/src/commands/describe.rs:490`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/cmd/src/commands/describe.rs#L490), [`:495`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/cmd/src/commands/describe.rs#L495), [`:532`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/cmd/src/commands/describe.rs#L532), and [`:537`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/cmd/src/commands/describe.rs#L537)
- [x] [`hydrovu/src/lib.rs:498`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/hydrovu/src/lib.rs#L493-L499), the youngest-timestamp scan

The same pattern in settings
- [x] [`steward/src/ship.rs:975`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/ship.rs#L975) and [`:995`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/ship.rs#L995), the log-retention settings
- [x] [`steward/src/control_table.rs:1032`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/control_table.rs#L1032), the birth timestamp

The rule for the repair: **absent** metadata means unknown and selects the conservative full read; **malformed** metadata is an error that names the file, version, and key. **Resolved by:** Step 0b, made structural by Step 2.

### D5. Reads address records by version number

tlogfs can hold several records that carry the same version number and preserves each one's identity ([`schema.rs:460`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/schema.rs#L460-L461)). The read API takes only the number: [`read_file_version(id, version: u64)`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tinyfs/src/persistence.rs#L247). Two series paths read by number: [`oteljson::version_reader`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L345) (read at L354) and [`cache_listed_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L793). The OTLP code states the limitation [beside `ambiguous_versions`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L106-L108): "A point-read takes only a version number, not an individual record ID."

**Cost in #232:** a repeated version number read another record's bytes. `ambiguous_versions`, added in `6a81a0c5`, detects repeats and falls back to the record-preserving full read. The fallback is correct and costs a full read whenever a series repeats a version number. **Resolved by:** Step 4.

### D6. Cache identity is hand-versioned

Cache keys carry hand-edited version strings:

- [`ROW_RECIPE = "oteljson:per-file-pivot:v4"`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L53-L55), which four commits in #232 edited
- [`partition:v3`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L3771), introduced and re-versioned in #232
- nine `:v1` salts: [`legacy_bounds.rs:76`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/jsonlogs/legacy_bounds.rs#L76), [`pump_state/mod.rs:73`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/pump_state/mod.rs#L73), [`sql_derived/mod.rs:1836`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L1836), [`timeseries_pivot/mod.rs:323`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/timeseries_pivot/mod.rs#L323), [`timeseries_join/mod.rs:357`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/timeseries_join/mod.rs#L357), and [`temporal_reduce/mod.rs:659`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L659), [`:673`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L673), [`:686`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L686), [`:2844`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L2844)

A semantic change to a reader or a key depends on someone remembering the bump. A missed bump silently reuses rows computed under the old meaning. **Resolved by:** Step 5.

### D7. Sessions built outside the production configuration

tlogfs builds the production DataFusion session once ([`persistence.rs:2826–2898`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L2826-L2898)): a `FairSpillPool` sized by `POND_MEMORY_LIMIT_MB`, a cache manager, Parquet filter pushdown and reordering, file groups split by statistics, and a 64 KiB metadata size hint. [`complete_session_setup`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L2931-L2941) registers the TinyFS object store on it; that is the only production registration.

At the incident revision provider code built its own sessions. Step 1 removed
the throwaway contexts and made schema discovery inherit the transaction's
runtime and query options:

- [x] five bare `SessionContext::new()` calls: [`format_cache.rs:367`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format_cache.rs#L367), [`provider_api.rs:426`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L426), [`:441`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L441), [`sql_derived/mod.rs:970`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L970), and [`:1011`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L1011)
- [x] [`temporal_reduce/mod.rs:977`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L977), which shared the production runtime but started from a default `SessionConfig`

A bare session uses DataFusion's default runtime and configuration: an unlimited memory pool, so operators run entirely in memory; default Parquet options; and an object store registry that lacks `tinyfs://`.

Other production scans now use `utilities::query_session` or their caller's
session. The three exceptions are schema-only validation and test helpers:

- [x] steward: `content_tree.rs` [1885](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_tree.rs#L1885), [2147](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_tree.rs#L2147), [2276](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_tree.rs#L2276), [2325](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_tree.rs#L2325), and [2809](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_tree.rs#L2809); host-mode transactions in `host.rs` [89](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/host.rs#L89), [124](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/host.rs#L124), and [235](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/host.rs#L235); [`fsck.rs:158`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/fsck.rs#L158); [`inner_control/table.rs:877`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/inner_control/table.rs#L877); and [`reclaim.rs:120`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/reclaim.rs#L120)
- [x] sync-store: [`store.rs:1043`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/sync-store/src/store.rs#L1043) and [`publication.rs:444`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/sync-store/src/publication.rs#L444)
- [x] tlogfs: [`persistence.rs:1281`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L1281), in `query_oplog_by_txn_seq`
- [x] hydrovu: [`lib.rs:609`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/hydrovu/src/lib.rs#L609), in `find_archive_youngest_micros`
- [x] query-foundation: SQL validation at [`sql.rs:279`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/query-foundation/src/sql.rs#L279), and the test kit at [`testkit.rs:155`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/query-foundation/src/testkit.rs#L155), which compiles into production
- [x] tinyfs: [`ProviderContext::new_for_testing`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tinyfs/src/context.rs#L490-L492), which compiles into production

**Cost in #232:** CI failure 1. [`build_multi_file_provider`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L1151) puts queryable files in one `tinyfs://` `ListingTable` and data-cast files in `MemTable`s, then [`union_providers_to_memtable`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L967-L986) collects their union in a bare session. `6a81a0c5` routed captured rollups through the production session (`read_source`). `sql-derived` still reaches the same union when one pattern matches both a queryable series or table file and a `FilePhysicalVersion` file; that path predates #232 (its current form dates from [`6c5a48e0`](https://github.com/jmacd/watertown/commit/6c5a48e0)) and fails with the same error. The existing tests exercise all-data-cast unions ([`sql_derived/mod.rs:1989`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs#L1989)). The union also holds every row in memory. **Resolved by:** Step 1.

### D8. Look-alike factories

[`temporal-reduce`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4156) accepts glob patterns and produces a directory; [`temporal-reduce-series`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4163) takes one exact logical source URL and produces a table. Its [error](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4119) states the requirement and leaves the reader to find the alternative. Switching factories in the [CI failure 2 fix](https://github.com/jmacd/watertown/commit/c2ca1401) took five edits: the factory name, the entry type (`TableDynamic` to `DirectoryDynamic`), `resolution: 1h` to `resolutions: [1h]`, a new `out_pattern: all`, and a read URL that gained `/all/res=1h.series`.

**Cost in #232:** CI failure 2, a fixture that passed a wildcard to the exact-source factory. **Resolved by:** Step 6.

### D9. Very large files

| File | Lines | Tests start at |
|---|---|---|
| [`provider/src/factory/temporal_reduce/mod.rs`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs) | 9,589 | L4504; `impl TemporalReduceSqlFile` alone is L534–2771 |
| [`tlogfs/src/persistence.rs`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs) | 9,002 | L5877 |
| [`steward/src/content_pull.rs`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/src/content_pull.rs) | 5,848 | L5284 |
| [`provider/src/factory/sql_derived/mod.rs`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/sql_derived/mod.rs) | 4,859 | L1900 |

Most repair steps change `temporal_reduce/mod.rs`; at this size each diff is hard to review and each conflict hard to resolve. **Resolved by:** Step 0c (tests move out) and Step 6 (production split).

The [debt ledger, §6](debt-ledger.md#6-modules-too-large-to-change-safely) tracks the later storage splits. It also names the fixture that compares each incrementally committed tree and manifest root against a fresh calculation from the pond's rows.

### D10. Comments that keep copies in step

These comments mark seams where two code paths must agree. Each repair step deletes the comments its seam no longer needs.

- [`provider_api.rs:1311`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1311): "Match the byte reader"
- [`tlogfs/src/schema.rs:446`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/schema.rs#L444-L447): steward's content fold "must agree with the read path exactly or a mirror silently under-replicates"
- [`tlogfs/src/persistence.rs:5542`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L5540-L5547): disagreement "would mean the writer told two different code paths two different truths"
- [`format/oteljson/mod.rs:106`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L106-L107): "A point-read takes only a version number, not an individual record ID"
- [`factory/temporal_reduce/mod.rs:2514`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L2514-L2515): "This append changes the byte stream, not the OTLP input rows. Leaving it out of the metric source map permits Plan::Reuse."

## Part 3: Repair plan

This is the original plan for the repairs now on `main`. Each step targeted a defect listed above; the Step 0a harness supplied the acceptance criteria.

| Step | Work | Resolves | Depends on |
|---|---|---|---|
| 0a | Cold-versus-warm differential harness | A pass/fail oracle for every later step | — |
| 0b | Loud metadata decoding | D4 | — |
| 0c | Move tests out of `temporal_reduce/mod.rs` and `persistence.rs` | D9, in part | — |
| 1 | One session builder | D7 | 0a |
| 2 | Typed version metadata | D3, D4 | 0a, 0b |
| 3 | Contribution hook on `FormatProvider` | D1, D2 | 2 |
| 4 | Record identity in reads | D5 | 0a |
| 5 | One resolved read plan per site; derived cache identity | D1, D6 | 3, 4 |
| 6 | Factory naming; production split of `temporal_reduce` | D8, D9 | 5 |

Steps 0a, 0b, and 0c were independent. Steps 1 and 4 depended on 0a, and Step 2 depended on both 0a and 0b.

### Step 0a: Differential harness

Compute each scenario two ways: through the warm path (caches, sidecars, captured partitions, partial aggregates) and through a reference read of the original byte streams with caching and source maps off. Compare rows **and** schema.

1. The same rows appended with different boundaries give the same result (the 3-versus-2 pivot).
2. A proven-empty append advances the raw offset; an idle retry changes nothing; the warm rollup rewrites nothing.
3. A second derived file over the same bytes changes the count; an alias to the same target leaves it unchanged; a dangling link reports an error for its own site while other sites stay readable.
4. Records that share a version number are each read once.
5. Reordered JSON keys keep their meaning; an invalid point fails at its source offset and leaves the ingest offset in place.
6. Capsule export then import preserves bytes, attributes (arrays included), and query results.
7. A `sql-derived` pattern over a series file plus a `FilePhysicalVersion` file returns their union. This scenario lands with Step 1.
8. A file of several hundred chunks with interleaved time ranges reads under the production memory pool, with a plan of constant width as chunks accumulate. This scenario lands with Step 1, which gives tests the production session.

Seeds:

- Contract: the [ingest documentation](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/logfile_ingest/documentation.md#L53-L87)
- `tlogfs/src/tests/dynamic_lineage.rs`: [`bounded_otel_reads_each_record_of_a_repeated_version`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/tests/dynamic_lineage.rs#L254), [`repeated_jsonlogs_chunks_update_a_warm_count`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/tests/dynamic_lineage.rs#L371), the [`read_counts`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/tests/dynamic_lineage.rs#L444) helper, and [`warm_captured_count_includes_each_derived_file_with_shared_inputs`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/tests/dynamic_lineage.rs#L477)
- `factory/temporal_reduce/mod.rs`: [`captured_reductions_apply_the_same_parquet_cast_as_sql_patterns`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4835), [`empty_otel_rotation_preserves_partition_rows_schema_and_cache`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L4941), and [`empty_source_with_explicit_columns_preserves_output_schema`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/factory/temporal_reduce/mod.rs#L5074)
- [`zero_point_proof_requires_the_exact_object_regardless_of_key_order`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/format/oteljson/mod.rs#L614), [`cached_otel_reads_skip_zero_point_versions_before_io`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/provider/src/provider_api.rs#L1543), the capsule round trip [`imports_every_node_kind_and_verifies_the_logical_contract`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/steward/tests/capsule_import_test.rs#L228), and testsuite scripts [`054`](https://github.com/jmacd/watertown/blob/ad9f75e3/testsuite/tests/054-logfile-ingest-event-time-bounds.sh) and [`056`](https://github.com/jmacd/watertown/blob/ad9f75e3/testsuite/tests/056-logfile-ingest-record-alignment.sh)

**Done when:** scenarios 1–6 run in the required CI check.

The required workspace test suite exercises the following pairs. The OTLP
reference decodes the original bytes as a single file, with no version listing,
sidecars, lineage or source map. The warm arm opens the normal pond provider.

| Scenarios | Regression test |
|---|---|
| 1, 2, 5 | `cmd/tests/otlp_differential.rs`: run the actual ingester, compare the archive, pivot and hourly sum after each append, and check the version count and aggregate file modification times on an idle retry. `cached_otel_reads_skip_zero_point_versions_before_io` also exercises a reordered proof. |
| 3 | `warm_captured_count_includes_each_derived_file_with_shared_inputs`: compare a warm count with a SQL count over explicit membership, including an alias and a separate dangling capture. |
| 4 | `bounded_otel_reads_each_record_of_a_repeated_version`: compare the warm pivot with the complete original byte stream before checking the version watermark. |
| 6 | `imports_every_node_kind_and_verifies_the_logical_contract`: compare OTLP results in the source and restored ponds with the same original stream, alongside the byte and attribute checks. |
| 7 | `mixed_parquet_cast_and_series_scan_in_the_transaction_session`: a `sql-derived` union reads a TinyFS series and the current data-file revision, preserving duplicate rows. |
| 8 | `otel_interleaved_chunks_scan_at_constant_width`: check the rows and maximum stage width for 320 chunks with the production memory pool and Parquet settings. |

### Step 0b: Loud metadata decoding

Make the metadata accessors return `Result` and follow the compiler to every caller; the D4 checklist, which came from a pattern search, is the starting point. A malformed version value becomes an error that names the file, version, and key, and a malformed setting names its key. Absence keeps its "unknown" meaning. **Done when:** the D4 checklist is empty and every metadata accessor reports a parse failure as an error.

### Step 0c: Move tests out

Move the `temporal_reduce/mod.rs` tests (L4504–9589) to `temporal_reduce/tests.rs`, and the `persistence.rs` test modules to child files. These are pure moves; review them with `git diff --color-moved`. **Done when:** the test list is unchanged and `temporal_reduce/mod.rs` is about 4,500 lines.

### Step 1: One session builder

One constructor derives every provider session from the production session: the same `RuntimeEnv` (memory pool, object store registry, cache manager) and the same `SessionConfig`. Replace the six provider constructions in D7, and prefer returning `DataFrame::into_view()` from the union over collecting into a `MemTable`, so the caller's memory pool governs execution. Then ban `SessionContext::new` and its variants with Clippy's `disallowed-methods` in `clippy.toml`, with an `#[allow]` on the builder. CI's [Clippy run](https://github.com/jmacd/watertown/blob/ad9f75e3/.github/workflows/rust-ci.yml#L77) lints non-test targets, so tests keep their own sessions and the ban reaches the eighteen other production constructions in D7: the ones that scan pond data or serve queries move to the builder, and the rest carry an `#[allow]` that states the reason. **Done when:** Clippy rejects a new bare session in production code, each existing construction uses the builder or states its reason, and harness scenarios 7 and 8 pass.

### Step 2: Typed version metadata

`tinyfs::LogicalAttributes` now carries a checked JSON object, typed timestamp
and OTLP accessors, and the canonical bytes used in leaf identity. The
in-memory and TLogFS writers accept the same type. Capsule import applies
attributes to the version writer before shutdown for both series and ordinary
files; the round-trip scenario includes nested arrays on an ordinary file.
Plain host files cannot store pond attributes and report that limitation.
The existing canonical encoder and its golden hash tests still define the wire
format. No stored leaves are migrated or rehashed.

One module owns every metadata key and attribute: the event-time range, logical attributes, OTLP proofs, `gauge_columns`, and the timestamp column. Attribute values are JSON values. One writer replaces the raw-bytes `set_exact_logical_attributes`, and one reader replaces `ExtendedAttributes::from_json` and the by-name lookups. "Verified empty", "validated point-time range", and "unknown" become enum variants. Legacy forms decode in this module only, so removing older formats after migration touches one file. **Done when:** the eleven files in D3 use the typed API, series and non-series capsule entries restore through one path, and the string `"extended_attributes"` appears only in this module and the storage schema.

### Step 3: Contribution hook

Add a `FormatProvider` method that maps typed version metadata to `Empty`, `Range(start, end)`, or `Unknown`, with `Unknown` (full read) as the default. One generic function combines that answer with the query's time range, and every D1 site calls it. OTLP's proofs move behind the hook. **Done when:** production `oteljson::` calls and `"oteljson"` scheme comparisons appear only under `format/` and in the format registry, and the D1 checklist is empty.

**Shipped in [jmacd/watertown#235](https://github.com/jmacd/watertown/pull/235).** `FormatProvider::contribution` returns `Empty` or `Rows { min_event_time, max_event_time }` with optional bounds. The default uses recorded bounds, so native and jsonlogs reads keep their pruning. Step 5 completed the two remaining D1 items: current-revision selection and captured-source membership.

### Step 4: Record identity in reads

Give each live record an identity (for example, its version number plus a record ordinal or content hash) and add a read that takes it. Series readers and cache listing read by record; version-number reads remain for current-version semantics. **Done when:** `version_reader` and `cache_listed_versions` read by record, `ambiguous_versions` is deleted, and harness scenario 4 passes on the cached path.

**Shipped in [jmacd/watertown#235](https://github.com/jmacd/watertown/pull/235).** Series reads use `tinyfs::RecordName { version, occurrence }`: listings, the byte stream and `tinyfs://` object-store paths (`version/N_k.parquet`) agree on which record to read. Sidecar names and source identities include the occurrence when nonzero. Steward's content tree still uses version numbers; its fold refuses live records sharing a number and `pond fsck` lists them. That storage work is tracked in [ledger §5](debt-ledger.md#5-compatibility-to-retire-after-migrations).

### Step 5: One resolved read plan

Resolve once per site and transaction: the contributing records, the decision for each, and each excluded input with its reason. Schema discovery, execution, freshness, lineage, and sidecars all consume that plan. Cache identity becomes the plan's hash plus one declared semantic version per reader or recipe, kept beside the reader and pinned by a golden-output test, so an output change without a version change fails CI. **Done when:** `captured_sites`, `discover_sources`, `resolve_source_files`, `schema_representative`, and `source_range` read the plan, each D6 salt is a declared reader or recipe version under a golden-output test, and harness scenario 3 passes.

**Shipped in [jmacd/watertown#236](https://github.com/jmacd/watertown/pull/236), as two shared operations rather than one plan value.** `provider::sources` selects files; `Provider::discover_node_contents` caches record listings used for discovery, lineage and cached reads. Event-time metadata still has a direct listing, and schema inference can create a separate memo. Seven `provider::cache_identity::Recipe` versions are hashes of golden output and replace the hand-edited D6 salts. Harness scenario 3 covers two distinct derived files, an alias and a dangling terminal link. The ledger records the later [source-selection cleanup](debt-ledger.md#2-rules-with-more-than-one-owner) and [derived-source coverage](debt-ledger.md#4-coverage-left-by-step-5).

### Step 6: Factory naming and the production split

The exact-source error names `temporal-reduce` as the glob-capable alternative; alternatively, one factory accepts both forms. Split the production code of `temporal_reduce/mod.rs` along the plan's seams: configuration and membership, plan, SQL generation, directories, and factory registration. **Done when:** the error names the alternative and each new module holds one of those responsibilities.

**Merged in [jmacd/watertown#237](https://github.com/jmacd/watertown/pull/237).** `temporal-reduce-series` directs wildcard inputs to `temporal-reduce`. In the [factory directory](../../../crates/provider/src/factory/temporal_reduce/), `mod.rs` registers both factories; `config.rs` validates configuration, `membership.rs` resolves sources and their schemas, `plan.rs` builds query providers, `rollup.rs` maintains the incremental segments, `sql.rs` constructs aggregate expressions, and `directory.rs` exposes sites and resolutions. The split preserves the existing query and cache behavior.

## Process changes

- **Ship correctness apart from optimization.** Archiving the envelope and advancing the offset fixed the stall, and a version without a proof is read in full and gives the right answer. That fix could have merged first; the warm-rollup work would follow in its own PR and pass the harness before merging.
- **Write the three-line contract first:** what changes in the archive, what changes in the query result, and what work the cache may skip. Name one example that changes only the bytes and one that changes only membership.
- **Fix the class, then the instance.** When review finds a disagreement, list every copy of the rule before changing one. Steps 3 and 5 moved the contribution and source-selection rules out of the D1 call sites so later changes can use their shared implementations.
- **Make configuration errors name the fix,** and run harness scenarios that use real factory configurations early in CI.

## Checked and sound

- [`collapse_file_series_for_test`](https://github.com/jmacd/watertown/blob/ad9f75e3/crates/tlogfs/src/persistence.rs#L1518-L1530) writes merged rows that keep only the timestamp column among their attributes, and it is a `#[cfg(test)]` fixture. Its doc comment records that the row-rewriting production collapse is retired, that native-v2 production user series cannot create the merged shape, and that only the reserved manifest index uses the full-history sentinel. OTLP readers treat a version without a proof or `gauge_columns` as unknown and read it in full.
- At the incident revision, the non-required [Audit Rust dependencies](https://github.com/jmacd/watertown/blob/ad9f75e3/.github/workflows/rust-ci.yml#L23-L36) check reported the same 21 RUSTSEC advisories on `main` ([run 46032683436](https://github.com/jmacd/watertown/actions/runs/46032683436)) as on jmacd/watertown#232.
