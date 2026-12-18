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
copy of a rule while missing others (see the
[OTLP retrospective](docs/planning/0107-cleanup-dec-2026/watertown-otlp-retrospective.md)).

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
- **Failures are loud.** Return errors to the caller. When that is impossible,
  log the failed operation, its target and the error.

### Reviewing storage and catalog reads

- Follow each `Result` to its caller. Only a documented absence (`Ok(None)`
  or a specific not-found error) can mean "empty" or trigger initialization.
  Never create a replacement, assume version zero or report success on an
  arbitrary read failure. Preserve permission, corruption and I/O diagnostics.
- Check what `.ok()`, `.unwrap_or(false)`, `Err(_)`, `let _ =` and `_ =`
  discard. `_ = operation()?` propagates the error and discards only the
  successful value. A missing optional setting can have a default; a failed
  settings read is a different outcome.
- Make required state explicit. Pass a transaction guard rather than adding
  an alternate path for a missing transaction. Keep intentional no-change
  writes distinct from failed writes. Gate incomplete APIs instead of making
  callers guess which runtime errors mean "not implemented".
- Give cleanup one owner. Use `provider::TemporaryTable` for temporary SQL
  bindings. Finish before returning success; use `finish_with` to preserve
  both query and cleanup errors. Log cleanup failures in `Drop`.
- A fallback needs a named trigger and a correctness argument. For example,
  rebuilding a missing derived cache from authoritative data is valid;
  returning an empty answer when the source cannot be read is not. Make
  degraded operation observable and cover both the allowed case and a real
  failure at the layer that owns the decision.

### Maintaining the planning history

- **Find prior work first.** Before drafting, implementing or reviewing a
  plan, search the [planning history](docs/planning/README.md). Point out
  related efforts, what shipped and what remains open. Recommend whether
  the work continues an effort or warrants a new one.
- **Group by effort.** Follow [Adding to the history](docs/planning/README.md#adding-to-the-history).
  Keep plans, designs, investigations and retrospectives together under
  `docs/planning/NNNN-description/`. Reuse the folder for related notes.
  Give a new decision or later redesign the next unused four-digit number
  and link the efforts both ways. Never renumber existing folders.
  Keep current procedures in the [manual](docs/README.md#where-to-make-a-change).
- **Record the outcome.** In the effort's `README.md`, link the original
  documents, give the first record date (UTC) and distinguish the proposal
  from implementation, deferrals and deployment. Cite revisions and PRs
  as evidence becomes available. A merged plan alone is still **Proposed**.
  When work changes the outcome, update the introduction and chronological
  index together. Preserve the original documents' dated claims.
- **Enforce the layout.** Before committing, check the diff for misplaced
  plans, including loose files at the repository root, in `docs/` or in a
  revived `docs/archive/`. Verify the index entry, matching status, document
  links, related efforts and previous/next navigation. Fix omissions in
  your changes; flag them as blockers when reviewing others' changes.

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
- [ ] Do affected plans follow the [planning history rules](#maintaining-the-planning-history)?
- [ ] Are all required checks green, with any failure diagnosed?
- [ ] Am I leaving PR creation and merging to the human?
