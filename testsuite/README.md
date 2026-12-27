# Watertown Test Framework

> See [AGENT_INSTRUCTIONS.md](AGENT_INSTRUCTIONS.md) for the full testing workflow.

The [manual authoring workflow](../docs/README.md) maps the four pilot pages
to reusable [example packages](examples/README.md) and numbered assertions.
Update migrated topics in `docs/manual/`; other topics remain in the existing
reference until individually reviewed and migrated.

## Quick Start

```bash
cd testsuite

# Build container (first time)
./build-image.sh

# Run a test by number
./run-test.sh 032

# Interactive mode
./run-test.sh --interactive
```

## Inspect Sprintr recordings

`run-test.sh` prints a `Sprintr:` directory for each test. `run-all.sh`
prints the parent for the whole suite. Every `pond` process writes a
separate recording, including calls from helpers, expected failures, help
and usage errors. Repeating a test creates a new directory. `--output`
and `--save-result` are independent of recording.

The default location is `target/testsuite-sprintr/` at the Watertown root.
Set `TESTSUITE_SPRINTR_ROOT` to put subsequent runs on another disk. Rebuild
the test image once before using `--no-rebuild` with a new recorder.

```text
suite-<time>.<id>/                     # run-all.sh only
  057-documentation-csv-example-<time>.<id>/
    <time>-cat-<execution-guid>/
      manifest.json                    # argv, outcome, duration, events, files
      capture/                         # logs, log_attrs, resource_attrs, scope_attrs
```

From the Watertown root, list the calls in a run and open one `capture/`
directory in the [local viewer](../README.md#record-a-sprintr-log):

```bash
run=target/testsuite-sprintr  # or the directory printed by the runner
find "$run" -name manifest.json -exec jq -r \
  '[.started_at, .command_outcome, .events, (.argv | @sh), input_filename] | @tsv' {} + | sort

manifest=$(find "$run" -name manifest.json -path '*-cat-*/manifest.json' -print -quit)
if [[ -n "$manifest" ]]; then
    sprintr-serve "$(dirname "$manifest")/capture"
fi
```

A failed `pond` command can have a complete recording. Skip hidden staging
directories and `INCOMPLETE` markers. The suite uses threaded OTAP Parquet
with argument and query detail, without native stacks. Local recordings
stay on disk until you remove them.

GitHub Actions retains `sprintr-<job>-<attempt>` artifacts for three days,
including after failed tests. These artifacts are public. Use only test
data and disposable credentials in fixtures. The site output and the
published manual stay separate from the recordings.

## Directory Structure

```
testsuite/
├── tests/              # Saved passing tests (NNN-name.sh)
├── results/            # Failure/confusion reports
├── active/             # Work-in-progress tests
├── run-test.sh         # Main test runner
├── AGENT_INSTRUCTIONS.md  # Full workflow instructions
├── WORKFLOW.md         # Iteration loop
└── BACKLOG.md          # Test queue
```

## The Loop

Every session follows:

```
RUN TEST → CLASSIFY → DISCUSS → FIX → SAVE
```

| Result | Action |
|--------|--------|
| ✅ Success | Save to `tests/`, update the authoritative `docs/manual/` page if needed |
| ❌ Bug | Report to user, propose proper fix |
| ❓ Docs wrong | Fix `docs/manual/` and its shared executable fixture |
| 🤷 UX confusing | Discuss before changing |

## Container Environment

- `pond` binary at `/usr/local/bin/pond`
- Fresh `/pond` directory each run
- `POND=/pond` environment variable preset
- S3/MinIO available via docker-compose
