# AGENTS.md — Working rules for Watertown

Watertown is developed on its own and as the `watertown` submodule of
`jmacd/caspar.water`. Inside that pair, `caspar.water/AGENTS.md` adds the rules
for the pair (submodule pointer, state report, and the two lifecycles). The
rules below apply everywhere.

## 1. Branches

- The human owns branches. The agent never runs `git checkout`, `git switch`,
  `git branch`, or `-b`, and never creates, renames, or deletes branches.
- The agent works on whatever branch is checked out. When new work needs a
  fresh branch, the agent says so, suggests a descriptive name
  (`jmacd/<topic>`), and stops.

## 2. History and PRs

- Never `git commit --amend` or `git rebase`. Reconcile a diverged branch by
  merging `origin/main`.
- The agent pushes commits to the checked-out branch. The human decides when a
  branch becomes a PR and merges it; the agent opens a PR only when asked.
- Branches are long and PRs are few: each PR costs a full CI run and a new
  image, and each branch switch must be repeated across every checkout.
- PRs squash-merge with the PR title and body as the commit message. Write the
  body as unwrapped prose; GitHub appends the commit trailers.

## 3. Change discipline

These rules come from jmacd/watertown#232, whose review rounds kept fixing one
copy of a rule while missing others (see
`docs/watertown-otlp-retrospective.md`).

- **One concern per commit.** A branch may carry several concerns. Each commit
  holds one, and a correctness fix is its own commit, ahead of any
  optimization or feature that builds on it. Because PRs squash-merge, the PR
  description lists each concern with one line.
- **Contract first.** Before writing code, state what behavior changes and
  name one case the change must leave alone, in the commit message and the PR
  description.
- **Fix the class.** When review finds a defect, list every place that
  implements the same rule before changing any of them, and put the list in
  the PR description. If a second review round finds the same class of
  defect, stop patching and give the rule a single owner.
- **Red means not ready.** Check `gh pr checks` and read every failing
  required check before calling a PR ready. Diagnose a failing test as a code
  bug or a test bug, and state which in the commit message.
- **Mechanical guards over prose.** Enforce rules with a type, a Clippy lint
  (for example `disallowed-methods` in `clippy.toml`), or a differential test
  rather than a comment or a doc instruction.
- **Failures are loud.** Errors fail fast or are logged as errors; nothing
  degrades quietly to a default. See `docs/fallback-antipattern-philosophy.md`.

## 4. Validation

Agents run the checks CI runs before tests, and leave tests and benchmarks to
CI:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-features -- -D warnings
cargo check --workspace --tests
```

## 5. Quick checklist for agents

- [ ] Am I working on the already-checked-out branch (not creating one)?
- [ ] Did I avoid amend and rebase?
- [ ] Does each commit carry one concern, with its contract stated?
- [ ] Did I list every copy of a rule I changed?
- [ ] Are all required checks green, with any failure diagnosed?
- [ ] Am I leaving PR creation and merging to the human?
