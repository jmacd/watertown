---
title: Instance settings
doc_id: reference:settings
---

# Instance settings

`pond config` shows the selected pond's identity, factory modes and stored
settings. `pond config set KEY VALUE` stores a string in this replica's
control table. It does not change a factory's YAML, another replica, or a
process environment variable. Keep a record of the intended settings outside
the pond so you can reapply them after restore or control-table reconstruction.

## Delta log retention

| Key | When absent | Affects |
|---|---|---|
| `maintenance.control_log_retention_minutes` | 5 minutes | Old Delta log files and superseded checkpoints for the local control table. |
| `maintenance.data_log_retention_minutes` | Data table's retention policy (normally 30 days) | Old data-table Delta log files, which readers or recovery workflows may still need. |

These settings control Delta log cleanup, not logical series retention.
`pond maintain --prune` is a separate operation on control history and
preserves settings. See [housekeeping](../guides/operations.md#housekeeping).

For example, to keep a one-day data-log window on a high-churn **scratch
pond**, first confirm that no reader or recovery procedure needs older log
files. Select the instance explicitly:

```bash
pond --pond "$SCRATCH_POND" config set maintenance.data_log_retention_minutes 1440
pond --pond "$SCRATCH_POND" config
```

Values are nonnegative whole minutes. A successful `config set` confirms
storage, not semantic validity. Maintenance rejects invalid or out-of-range
durations rather than silently applying the default. Correct the value with
`config set` and inspect it again. Increasing retention later cannot restore
deleted history.

## Query memory

`POND_MEMORY_LIMIT_MB` sizes the DataFusion spill pool when a session is
created. The default is 512 MiB; the minimum accepted value is 64 MiB.
For example, `POND_MEMORY_LIMIT_MB=1024 pond ...` gives that invocation a
1 GiB pool, not a limit on total process memory. Set it in the environment
of the job or container that actually runs the query.

Malformed numeric input or a value below 64 logs a warning and selects
512 MiB. A value that overflows when converted to bytes is an error.

## Adding a setting

Use a stable dotted key in the owning crate. Steward loads settings at pond
open; `ControlTable::set_setting` persists the value and updates the cache.
Use the bare key with `get_setting`; Steward owns the `setting:` prefix.
Keep factory modes separate. Resolve and validate the value where it is
consumed, distinguish absence from malformed input, and document the default
and units here. Use a dedicated command for safety-sensitive changes such as
[capsule activation](../guides/capsule-recovery.md#review-before-activation).
