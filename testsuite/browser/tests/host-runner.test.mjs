import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

const runner = fileURLToPath(new URL("../../run-test.sh", import.meta.url));

test("container and compose runs keep independent captures after output cleanup and failure", () => {
  const dir = mkdtempSync(join(tmpdir(), "watertown-runner-"));
  const script = join(dir, `${basename(dir)}.sh`);
  const log = `/tmp/test-${basename(dir)}.log`;
  try {
    const captures = join(dir, "recordings with spaces");
    const env = {
      ...process.env,
      PATH: `${dir}:${process.env.PATH}`,
      CONTAINER_RT: "docker",
      TESTSUITE_SPRINTR_ROOT: captures,
    };
    writeFileSync(script, "#!/bin/bash\n");
    writeFileSync(join(dir, "timeout"), `#!/bin/bash
shift 2
exec "$@"
`, { mode: 0o755 });
    writeFileSync(join(dir, "docker"), `#!/bin/bash
set -eu
case "$1 $2" in
  "image inspect"|"compose version") exit 0 ;;
esac
mode=$1
while [[ "$1" != "run" ]]; do
  if [[ "$1" == "down" ]]; then exit 0; fi
  shift
done
for arg in "$@"; do
  case "$arg" in
    *:/results/*) host=\${arg%:/results/*}; mount=\${arg##*:} ;;
    POND_SPRINTR_ROOT=*) root=\${arg#*=} ;;
  esac
done
[[ "$mount" == "$root" && -d "$host" ]]
echo "$mode" > "$host/marker"
exit "\${FIXTURE_STATUS:-0}"
`, { mode: 0o755 });
    for (const compose of [false, true]) {
      const args = [runner, "--no-rebuild", "--output", join(dir, "output")];
      if (compose) args.push("--compose");
      const status = compose ? 17 : 0;
      const result = spawnSync("bash", [...args, script], {
        env: { ...env, FIXTURE_STATUS: String(status) }, encoding: "utf8",
      });
      assert.equal(result.status, status, result.stdout + result.stderr);
    }
    const modes = readdirSync(captures).map(name =>
      readFileSync(join(captures, name, "marker"), "utf8").trim());
    assert.deepEqual(modes.sort(), ["compose", "run"]);
  } finally {
    rmSync(log, { force: true });
    rmSync(dir, { recursive: true, force: true });
  }
});

test("host tests receive no-rebuild and fail before execution if the image is missing", () => {
  const dir = mkdtempSync(join(tmpdir(), "watertown-host-runner-"));
  try {
    const runtime = join(dir, "container");
    const script = join(dir, "host.sh");
    writeFileSync(runtime, `#!/bin/bash
set -eu
[[ "$1 $2" == "image inspect" ]] || exit 92
exit "\${IMAGE_STATUS:-0}"
`, { mode: 0o755 });
    writeFileSync(join(dir, "timeout"), `#!/bin/bash
shift
exec "$@"
`, { mode: 0o755 });
    writeFileSync(script, `#!/bin/bash
# REQUIRES: host
set -eu
[[ "$#" == 1 && "$1" == "--no-rebuild" ]]
[[ -d "$POND_SPRINTR_ROOT" && "$POND_SPRINTR_ROOT" == "$TESTSUITE_SPRINTR_ROOT" ]]
echo "host received no-rebuild"
`);
    const env = {
      ...process.env,
      PATH: `${dir}:${process.env.PATH}`,
      CONTAINER_RT: runtime,
      IMAGE_STATUS: "0",
      TESTSUITE_SPRINTR_ROOT: join(dir, "captures"),
    };
    for (const flag of ["--no-rebuild", "-n"]) {
      const result = spawnSync("bash", [runner, flag, script], { env, encoding: "utf8" });
      assert.equal(result.status, 0, result.stdout + result.stderr);
      assert.match(result.stdout, /host received no-rebuild/);
    }
    assert.equal(readdirSync(env.TESTSUITE_SPRINTR_ROOT).length, 2);
    const missing = spawnSync("bash", [runner, "--no-rebuild", script], {
      env: { ...env, IMAGE_STATUS: "1" },
      encoding: "utf8",
    });
    assert.notEqual(missing.status, 0);
    assert.match(missing.stdout, /Image watertown-test:latest not found/);
    assert.doesNotMatch(missing.stdout, /host received no-rebuild/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
