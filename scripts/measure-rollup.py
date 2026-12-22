"""Measure rollup queries and materialization ticks on independent pond copies."""

import csv
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time


WRITERS = ("threaded", "legible")
MODES = ("off", "capture", "copy", "queue", "batch", *WRITERS)
TABLES = ("logs", "log_attrs", "resource_attrs", "scope_attrs")
LOCK = ("calls", "contended", "wait_ns", "max_wait_ns", "held_ns")
QUEUE = ("attempts", "rejected", "reused", "payload_bytes", "peak_pending_bytes",
         "accept_ns", "send_ns", "drain_ns")
SCHEDULED = ("unchanged", "tick")


def pipeline_stats(root):
    # A single partition suffices for this fixture. Each sealed batch adds
    # one resource row and one scope row per emitting thread in that batch.
    sql = """
        WITH logs AS (SELECT * FROM read_parquet('logs/_part_id=*/*.parquet')),
        r AS (SELECT parent_id, str AS guid FROM read_parquet('resource_attrs/_part_id=*/*.parquet')
              WHERE key = 'log.guid'),
        s AS (SELECT parent_id, "int" AS tid FROM read_parquet('scope_attrs/_part_id=*/*.parquet')
              WHERE key = 'log.thread'),
        attrs AS (SELECT parent_id, key, "int" AS val FROM read_parquet('log_attrs/_part_id=*/*.parquet')),
        a AS (SELECT parent_id, val AS seq FROM attrs WHERE key = 'log.record'),
        st AS (SELECT parent_id, val AS stmt FROM attrs WHERE key = 'log.statement'),
        defs AS (SELECT key FROM attrs WHERE starts_with(key, 'defs.log.statement:')
                 GROUP BY key HAVING count(*) = 1)
        SELECT (SELECT count(*) FROM logs), (SELECT count(*) FROM r), (SELECT count(*) FROM s),
               count(DISTINCT r.parent_id), count(DISTINCT s.parent_id),
               count(*), count(DISTINCT l.id), count(DISTINCT (guid, tid, seq))
        FROM logs l
        JOIN r ON l.resource.id = r.parent_id
        JOIN s ON l.scope.id = s.parent_id
        JOIN a ON l.id = a.parent_id
        JOIN st ON l.id = st.parent_id
        JOIN defs ON defs.key = concat('defs.log.statement:', st.stmt)
        WHERE guid IS NOT NULL AND tid > 0 AND seq >= 0
    """
    counts = subprocess.check_output(
        ["duckdb", "-batch", "-csv", "-noheader", "-c", sql], cwd=root, text=True,
    )
    rows, batches, scopes, used_batches, used_scopes, joined, ids, addresses = map(int, counts.split(","))
    if (batches, scopes) != (used_batches, used_scopes) or not rows == joined == ids == addresses:
        raise RuntimeError(f"invalid resource, scope, record or statement joins: {counts}")
    return rows, batches


def legible_stats(root, depth):
    path = root / "sprintr.jsonl"
    if any((root / table).exists() for table in TABLES):
        raise RuntimeError("legible recording created OTAP tables")
    stack_bytes = rows = 0
    with path.open("rb") as stream:
        for line in stream:
            event = json.loads(line)
            if "otel" in event or not line.endswith(b"\n"):
                raise RuntimeError("expected a complete native Sprintr line")
            if not rows:
                owner = event["attrs"]["watertown.process"]["$ref"]
                if not owner.startswith("log.process:") or owner not in event["defs"]:
                    raise RuntimeError("missing execution identity on the startup record")
            stack = event["attrs"]["log.stack"]
            if bool(stack) != bool(depth) or len(stack) > depth:
                raise RuntimeError(f"unexpected legible stack for depth {depth}")
            stack_bytes += len(json.dumps(stack, separators=(",", ":")))
            rows += 1
    subprocess.run(["sprintr", "replay", path], check=True, stdout=subprocess.DEVNULL)
    return rows, 0, 1, path.stat().st_size, stack_bytes


def recording_stats(root, mode, depth):
    if (root / "INCOMPLETE").exists():
        raise RuntimeError(f"{mode}: incomplete Sprintr recording")
    if len(list(root.glob("modules-*.json"))) != int(depth > 0):
        raise RuntimeError(f"{mode}: inconsistent module maps for depth {depth}")
    if mode == "legible":
        return legible_stats(root, depth)
    partitions = []
    file_count = size = 0
    for table in TABLES:
        files = list((root / table).glob("_part_id=*/*.parquet"))
        partitions.append({path.parent.name for path in files})
        file_count += len(files)
        size += sum(path.stat().st_size for path in files)
    if not partitions[0] or any(parts != partitions[0] for parts in partitions):
        raise RuntimeError("missing or mismatched OTAP partitions")
    if file_count != len(TABLES):
        raise RuntimeError(f"expected one file per OTAP table, got {file_count} files")
    rows, batches = pipeline_stats(root)
    stacks = subprocess.check_output(
        ["duckdb", "-batch", "-csv", "-noheader", "-c", """
            SELECT count(ser), sum(octet_length(ser))
            FROM read_parquet('log_attrs/_part_id=*/*.parquet')
            WHERE key = 'log.stack'
        """],
        cwd=root, text=True,
    )
    stack_rows, stack_bytes = map(int, stacks.split(","))
    if stack_rows != rows:
        raise RuntimeError(f"{mode}: inconsistent stack rows for depth {depth}")
    return rows, batches, file_count, size, stack_bytes


def profile_stats(stderr, mode, rows):
    def read(label, keys):
        pattern = f"^sprintr_{label} " + " ".join(rf"{key}=(\d+)" for key in keys) + "$"
        matches = re.findall(pattern, stderr.decode(), re.M)
        if len(matches) != 1:
            raise RuntimeError(f"{mode}: expected one {label} profile, got {matches}")
        return tuple(map(int, matches[0]))

    if mode == "threaded":
        if b"sprintr_lock " in stderr:
            raise RuntimeError("threaded producers unexpectedly used the serialized process writer")
        lock = (None,) * len(LOCK)
    else:
        lock = read("lock", LOCK)
        # Startup announces the logger through a scoped writer, before installation.
        calls, contended, wait, max_wait, _ = lock
        if not 0 < calls < rows or contended > calls or max_wait > wait:
            raise RuntimeError(f"{mode}: inconsistent lock profile {lock} for {rows} events")
    if mode == "copy":
        return lock + (None,) * len(QUEUE)
    queue = read("queue", QUEUE)
    attempts, rejected, reused, payload, peak, accept, send, _ = queue
    if attempts != rows or rejected or reused > attempts or not 0 < peak <= payload or send > accept:
        raise RuntimeError(f"{mode}: inconsistent queue profile {queue} for {rows} events")
    return lock + queue


def series(path, pond):
    return subprocess.check_output(
        ["pond", "cat", path, "--format=csv", "--sql",
         'SELECT "timestamp", "value" FROM source ORDER BY "timestamp"'],
        env=dict(os.environ, POND=str(pond)),
    )


def check_tick(phase, pond, expected):
    target = "/metrics/saved.series"
    description = subprocess.check_output(
        ["pond", "describe", target], env=dict(os.environ, POND=str(pond)), text=True,
    )
    versions = sorted(map(int, re.findall(r"^ +Version \d+: (\d+) rows", description, re.M)))
    if versions != {"unchanged": [4], "tick": [1, 4]}[phase]:
        raise RuntimeError(f"{phase}: unexpected materialized versions: {description}")
    if series(target, pond) != expected:
        raise RuntimeError(f"{phase}: materialized data differs from the source")


def measure(command, snapshot, expected, mode, depth, phase, profile=False):
    with tempfile.TemporaryDirectory(dir=snapshot.parent) as tmp:
        pond = shutil.copytree(snapshot, Path(tmp) / "pond")
        output = Path(tmp) / "recording"
        env = dict(os.environ, POND=str(pond))
        if profile:
            env["POND_SPRINTR_PROFILE"] = "1"
        if depth is not None:
            env["POND_SPRINTR_STACK_DEPTH"] = str(depth)
        if mode in WRITERS:
            env["POND_SPRINTR_DIR"] = str(output)
            # Exercise both the default and the explicit threaded spelling.
            if mode == "legible" or profile:
                env["POND_SPRINTR_WRITER"] = mode
        elif mode != "off":
            env["POND_SPRINTR_BENCH"] = mode

        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        start = time.perf_counter_ns()
        result = subprocess.run(command, env=env, capture_output=True)
        wall_ms = (time.perf_counter_ns() - start) / 1e6
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu_ms = (after.ru_utime - before.ru_utime + after.ru_stime - before.ru_stime) * 1000
        sys.stderr.buffer.write(result.stderr)
        result.check_returncode()
        if phase in SCHEDULED:
            check_tick(phase, pond, expected)
        elif result.stdout != expected:
            raise RuntimeError(f"{mode}: CSV differs from the unrecorded query")

        rows = batches = files = size = stack_bytes = 0
        if mode in WRITERS:
            rows, batches, files, size, stack_bytes = recording_stats(output, mode, depth)
        elif mode != "off":
            counters = re.findall(rb"^sprintr_(rows|stack_bytes|batches)=(\d+)$", result.stderr, re.M)
            if [key for key, _ in counters] != [b"rows", b"stack_bytes", b"batches"]:
                raise RuntimeError("missing counters; build pond with --features sprintr-bench")
            rows, stack_bytes, batches = (int(value) for _, value in counters)
        if mode != "off" and not rows:
            raise RuntimeError(f"{mode}: no recorded events")
        if mode in ("batch", "threaded") and not batches:
            raise RuntimeError(f"{mode}: no sealed batches")
        empty_bytes = rows * (2 if mode == "legible" else 1)
        if (depth == 0 and stack_bytes != empty_bytes) or (depth and stack_bytes <= empty_bytes):
            raise RuntimeError(f"{mode}: unexpected stack payload for depth {depth}")
        if profile:
            return rows, *profile_stats(result.stderr, mode, rows)
        return f"{wall_ms:.3f}", f"{cpu_ms:.3f}", rows, batches, files, size, stack_bytes


def main(phase, command):
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
        snapshot = shutil.copytree(os.environ["POND"], Path(tmp) / "snapshot")
        if phase in SCHEDULED:
            expected = series("/metrics/cpu.series", os.environ["POND"])
            modes = ("off", "copy", "queue", *WRITERS)
        else:
            # Advance only the original pond's cache for the next input append.
            expected = subprocess.check_output(command)
            count = {"cold": 2, "append": 4}[phase]
            header, row = csv.reader(expected.decode().splitlines())
            if header != ["buckets", "samples"] or list(map(int, row)) != [count, count]:
                raise RuntimeError(f"{phase}: unexpected rollup result {expected!r}")
            modes = MODES
        Path(f"{phase}.csv").write_bytes(expected)
        with Path(f"{phase}-measurements.csv").open("x", newline="") as stream:
            out = csv.writer(stream, lineterminator="\n")
            out.writerow(("phase", "round", "mode", "stack_depth", "wall_ms", "cpu_ms",
                          "rows", "batches", "data_files", "data_bytes", "stack_bytes"))
            for index in range(len(modes)):
                # Keep each pair adjacent, alternating which depth runs first.
                depths = (0, 10) if index % 2 == 0 else (10, 0)
                recording_rows = set()
                for mode in modes[index:] + modes[:index]:
                    for depth in (None,) if mode == "off" else depths:
                        stats = measure(command, snapshot, expected, mode, depth, phase)
                        if mode in WRITERS:
                            recording_rows.add(stats[2])
                        out.writerow((phase, index + 1, mode, depth, *stats))
                if len(recording_rows) != 1:
                    raise RuntimeError(f"{phase}: recording event counts differ: {recording_rows}")

        # Keep profiling clocks and try_lock out of the timed comparison.
        with Path(f"{phase}-profiles.csv").open("x", newline="") as stream:
            out = csv.writer(stream, lineterminator="\n")
            out.writerow(("phase", "round", "mode", "stack_depth", "rows", *LOCK, *QUEUE))
            probes = ("copy", "queue", "threaded")
            for index in range(len(probes)):
                for mode in probes[index:] + probes[:index]:
                    for depth in (0, 10):
                        stats = measure(command, snapshot, expected, mode, depth, phase, profile=True)
                        out.writerow((phase, index + 1, mode, depth, *stats))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
