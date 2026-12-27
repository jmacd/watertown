# Steward pre-commit hooks

**2026-12-27 UTC · Proposal.** A factory should be able to finish a local
derivation inside the transaction that supplied its inputs. Steward owns the
commit. Either the inputs and the derived changes become visible together,
or neither does. Ponds without hooks keep their existing behavior.

The first example is the [0108 alert ledger](../0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery).
A pressure alarm clears and a chlorine query fails during the same ingest.
The pond should contain the readings, the pressure recovery and the chlorine
evaluation failure at one transaction sequence. Azure can be offline.

## Where the hook runs

Today, [post-commit factories](../../../crates/steward/src/guard/post_commit/factories.rs)
either read a shared committed snapshot or open a separate write transaction.
Neither can add a row to the original commit. The
[transaction guard](../../../crates/steward/src/guard.rs) already has a place
for local work before it prepares the manifest and commits the data.

1. Finish the primary operation and close its writers and queries. If it
   failed, abort without running hooks.
2. For an opted-in producer write, run the configured hooks once, in lexical
   order, even if the producer appended nothing. Give them the open transaction,
   its sequence and one evaluation time. Each hook sees committed history and
   pending writes, including the completed writes of earlier hooks.
3. Require the transaction to be quiescent again. Only now decide whether
   anything changed, account for pending usage and [prepare the reserved
   nodes](../../../crates/steward/src/guard/reserved_nodes.rs). Include all
   hook writes in the same manifest and commit log entry as the inputs.
4. After a successful local commit, use the existing [post-commit dispatch](../../../crates/steward/src/guard/post_commit.rs).
   Preserve the independent backup attempt even when publication fails.

Use `/system/precommit/` as a proposed counterpart to `/system/run/`.
Require explicit eligibility in the [factory registry](../../../crates/provider/src/registry.rs)
and explicit selection by the producer. Take the hook list from committed
configuration at the start of the write. Configuration edits take effect on
the next eligible write. Start with one trusted, pond-local hook; ordinary
executable factories do not acquire this capability by default.

Hooks cannot commit, open child transactions, redispatch themselves, publish
host files, execute external programs or make network requests. Exclude
read-only runs, maintenance, post-commit child writes, import, replay and
restore. Replicas receive the recorded results rather than generating new
ones at a different time.

## Failure is sometimes a result

Keep the distinction at the factory boundary. Steward does not interpret
monitor rules or turn an arbitrary hook error into success.

| Outcome | What commits |
|---|---|
| A check evaluates successfully, including `unknown` | Observations and any transitions the rule establishes |
| A check cannot evaluate, but the transaction remains usable | Observations, other checks' transitions and a failure transition if newly failed |
| The hook cannot establish prior ledger state, stage its output or finish safely | Abort the write with a diagnostic; never commit a partial ledger |
| Status upload, email or backup fails after commit | The local commit stands. Report the failed operation and retry from committed state |

The monitor collects a result for each check before staging one batch of
changes. A failed query must release its resources and identify the check,
source and error. Keep detailed diagnostics local. After commit, publish a
safe explanation and alert the operator. Never substitute zero, silently skip a check, or
infer recovery from an error. A failed ledger read is different from a
known first use. If the transaction itself is unusable, surface the failure
through the job outcome; it cannot reliably record its own failure.

## An idle source can change state

An instrument can become overdue precisely because no new readings arrived.
The scheduled writer needs to reach the hook even on that tick.

| New observations | Transition | Data commit |
|---|---|---|
| Yes | Yes | One, containing both |
| Yes | No | Observations only |
| No | Yes | Transition only |
| No | No | None |

An unchanged evaluation must not append a heartbeat just to wake a sender.
The existing read-only timer can refresh the display, but only the designated
writer advances the ledger. Delivery must be able to retry without a new
commit: today a write no-op can retry remote pushes but skips the factory queue.

## First experiment and acceptance criteria

1. Start from `write_query_write_query_in_one_transaction` in the
   [Steward fixture](../../../crates/steward/tests/read_after_write_test.rs).
   Write a sample, let the hook derive a row, commit once and reopen.
   Verify both streams at one sequence. Force an error after staging output
   and verify neither change survives. Check that replay preserves the result
   without executing the hook.
2. Exercise the four cases above with a fixed clock. Check deterministic
   order, absence of recursion and unchanged behavior for a pond without hooks.
   Measure the extra work while holding the writer lock on a quiet tick.
3. Compare the real OTLP and derived-series inputs before and after commit
   at the same evaluation time. Verify newly appended readings are visible
   and the decisions agree. Start with a disposable pond, not Watershop.
4. Inject one check failure alongside a valid recovery. Verify the failure
   is recorded once, the other transition survives and backup is attempted.
   Reopen and evaluate again. Check that a repeated failure is quiet and
   successful evaluation clears only the monitor failure unless the readings
   also establish a change in the physical condition.

Pass only owned results across the commit boundary, never an open provider,
query plan or transaction handle. A proposed optimization is to reuse the
computed report after commit rather than query the same data twice. A crash
before publication must leave enough committed information to resume delivery.
The [0108 plan](../0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery)
owns notification policy and the email experiment.
