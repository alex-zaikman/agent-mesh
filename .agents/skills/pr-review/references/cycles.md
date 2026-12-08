# Cycles

One cycle = one full-PR review with every group, its verification, and its
fix round. Nothing needs an extra cycle to get fixed, the last cycle's
findings included. Fresh cycles shift focus and surface missed issues, so
later cycles never narrow to the fix area; closed no-fix records are the
only history their workers see. "Resolve the target and scope", "Preflight
signals", and "Simplify" run once, up front, in that order. The preflight
also runs without `--fix`; neither it nor simplify consumes a cycle. Resuming
the same run or restarting its cycle cap does not rerun it. Without `--fix`,
exactly one review runs, then the verdict-only close-out.

Convergence asks whether fixes are settling or each fix creates the next
problem. A fresh finding in code no fix touched is a missed issue, not a
signal: it's fixed like any other. Only fix-induced findings and regressions
can mark a run as not converging. A further cycle exists to review fixes that
changed behavior, so only behavior findings call for one.

**Classes.** The coordinator gives every verified finding, existing feedback
included, one class:
- **Behavior** — its fix changes what product code does: every E or F finding
  (each carries a proof); any other `issue:` in non-test code that is a real
  defect (wrong result, crash, race, leak, data loss); and any regression, at
  any severity.
- **Hygiene** — everything else: Test Quality violations, logging gaps, nits,
  and suggestions. They are fixed in the same round and are never by
  themselves a reason for another cycle.

**Ledger.** Record the SHA at each cycle's start. For every item verified
CONFIRMED or PARTIALLY RIGHT (own findings and existing feedback alike) add a
line: cycle, id, severity, class, `file:symbol`, invariant or concern broken,
fixing commit (once known), origin. Existing feedback has no severity; the
coordinator assigns one by the Comment bar. The coordinator assigns origin:
- `regression of <id>` — matched a thread this run fixed.
- `fix-induced from <parent id>` — its lines were last written by the
  parent's fix commit (blame against commits since cycle 1's start SHA; the
  `simplify` commit doesn't count).
- `fresh` — anything else.

Unverified, rejected, deferred, and dropped findings never enter the ledger;
a claim the skeptic drops becomes a no-fix record instead.

**Decide** after each cycle's verification, checking the rows in this order
and taking the first that matches. Deferred findings don't count in any row.

1. **Not converging** — any of:
   - **No net progress** (never in cycle 1): the previous cycle's fixes
     induced at least one verified `issue:` finding, and at least as many as
     the `issue:` findings they fixed.
   - **Fix chain**: a fix-induced finding whose parent was fix-induced.
   - **Regression**: a finding tagged `regression of <id>` (any severity), or
     an earlier fix's regression test going red.
   → Halt: see "On non-convergence".
2. **Converged** — no verified behavior finding this cycle (fresh,
   fix-induced, or from existing feedback), and row 1 didn't match. Possible
   as early as cycle 1. → Fix this cycle's hygiene findings in the same round
   and run the applicable validation checks from `address-review` Phase 5,
   then **stop the run**. Start no further cycle and no re-review, even with
   cycles left; those last fixes are unreviewed, so say so in the report.
   One exception, judged by the coordinator when it reviews that round's
   diff, by what the fixes did and not by their size: the round gets a review,
   so run the next cycle, if it did any of these:
   - changed what product code does;
   - restructured non-test code beyond the cited lines, such as logic moved
     or rewritten across functions or files;
   - removed or weakened what an existing test proves.

   Renames, comments, logging, local cleanups, and tests added or tightened
   need no review.
3. **Continue** — a verified behavior finding exists and row 1 didn't match
   (fresh findings and a single fix-induced bug are normal corrections): fix
   every finding, hygiene included, then run the next cycle.
4. **At the cap** (cycle N) rows 1–3 decide the same way, but no next cycle
   starts. The run is "capped": its last fixes are unreviewed, and the report
   says so.

**On non-convergence, stop patching and bring the user into the loop.**
Another local fix would be a bolt-on. Take the verdict-only close-out for
the whole cycle (hygiene findings stay unfixed too) so the verified
threads stay open as evidence, and start no further cycle. Then:

1. Design-review the hotspot: read its ledger lineage, name the shared root
   cause (unclear state ownership, a missing abstraction, an unmodeled
   lifecycle), and propose one or two design-level fixes with tradeoffs and
   blast radius.
2. Ask the user, naming the signal that fired and
   presenting it as "a real design issue, not patch material". Options: apply
   a proposed design fix, rethink it differently (their direction), or
   stop here with threads left open.
3. Wait. Apply no design change and open no issue without their answer.
4. If they pick a design change, have the fix stage apply it as one root-cause
   change and run the applicable checks from `address-review` Phase 5;
   the coordinator commits and pushes, then resumes the loop. Their decision
   restarts the cycle cap and the ledger lineage for that hotspot, even if the
   run had reached the cap, and the open threads reach the next cycle as
   unresolved digest items. If they stop, go to the final report.
