---
name: pr-review
description: Run a fixed-criteria, six-angle review of an open pull request only when a user explicitly asks for it; never on the agent's own initiative. Verify findings and existing feedback, publish one review, and optionally simplify and fix root causes with --fix for up to --cycles N rounds. Use address-review for supplied feedback alone.
compatibility: Requires git and the GitHub CLI (gh) for pull requests. Linked and follow-up issues use GitHub Issues, another tracker the user names, or local Markdown files. Uses the address-review skill, the code-conventions and test-conventions skills as review criteria, and with --fix the code-cleanup skill when it is installed.
---

# PR Review

Read [workflow-runtime.md](references/workflow-runtime.md) for runtime
capabilities, delegation limits, authorization, and cleanup. When delegation
is unavailable, the coordinator performs each role in turn as a separate pass,
keeps its verification requirements and phase boundaries, and discloses the
loss of independence.

A fixed-criteria review of an open PR:

1. A preflight reads CI and the PR's review history, once.
2. With `--fix`, a `simplify` pass cleans up the diff, once.
3. In each cycle, four lenses (A–D) scan the diff in parallel while Edge-Case
   Flow Analysis (E) and Logical Bugs (F) run a staged investigation. The
   coordinator posts the verified findings as one review of inline comments.
4. `address-review` gives a verdict on every open thread on the PR, whoever
   wrote it. With `--fix` it also fixes root causes. The coordinator pushes,
   replies on every thread, and resolves the settled ones.

Every fix targets the root cause. A wrapper, special case, or catch over the
symptom is a bolt-on and doesn't count.

## Invocation

`pr-review [target] [--fix] [--cycles N]`

- **target** — PR number, PR URL, branch name, or path. None: the PR open for
  the current branch.
- **--fix** — run `simplify` once before cycle 1, and fix findings in every
  cycle (see "Fixing"). Without it no code changes: one review is posted and
  existing open feedback gets a verdict-only close-out.
- **--cycles N** (default 3 with `--fix`, ignored without) — the maximum
  number of cycles. A cycle is one full-PR review plus its fix round. The
  preflight and `simplify` are not cycles.

## Resolve the target and scope

Draft PRs may be reviewed for early feedback. Whether a draft is ready is
decided by the repository's own PR rules; finishing this skill does not
promote a PR, establish mergeability, or waive missing validation.

Follow [pr-target-scope.md](references/pr-target-scope.md) before preparing
the workspace or running `simplify`. It resolves the target and PR state,
writes the scope statement every worker gets, and assesses the goal and owning
layer. Until the workspace is prepared, read PR code from the diff or the
fetched head, not from the current checkout.

- `RETHINK`: report the evidence and the recommended scope or design
  correction before entering the fix loop. Continue the read-only review where
  useful, and defer fixes that depend on the unresolved goal or architecture
  decision. Existing authorization for a concrete correction still applies.
- `UNCERTAIN`: put the open question in the report. It does not hold back
  fixes.

## Preflight signals (once, before cycle 1)

Read these with `gh` and `git` only, with no worker and no checkout, before
preparing the workspace. This applies with and without `--fix`, and is not
repeated before later cycles or when resuming the same run. Record the head
SHA they were read at.

- **CI** — `gh pr checks <n>`. Name failing checks at the top of the report.
  A job the repository skips for drafts is not a failure.
- **Disabled tests** — added lines that skip or disable a test (`skip`,
  `xfail`, `ignore`, `xit`, `todo`, `only`, `exclude`, …). Read each hit: a
  removal, a moved line, or an unrelated word is not one. Give real hits to
  group D as leads to verify.
- **Review history** — earlier rounds on this PR, resolved threads included.
  Fetch per [pr-feedback.md](references/pr-feedback.md), leaving out no-fix
  records, and read the PR's commits. A **round** is a review with inline
  comments, followed by commits. The numbers are starting points:
  - **Hotspot** — one file with at least 3 threads.
  - **Recurrence** — a new thread on the same function or block as an earlier
    one, after a commit touched it; or a comment posted after its thread was
    resolved.
  - **Fix-induced rounds** — new threads on commits made in response to the
    previous round, in two consecutive rounds.
  - **Many rounds** — at least 3.

Fix-induced rounds, or any two of the other history signals, mean earlier
fixes were not settling. Report the hotspot files, the thread counts, and the
concern the threads share as an unverified lead, and recommend the smallest
design investigation. The lead stays with the coordinator; reviewers do not
receive it. The review still runs. Under `--fix`, defer fixes in the hotspot
files until the user decides.

Then prepare the workspace per [pr-workspace.md](references/pr-workspace.md):
the repository, the PR head in sync, and with `--fix`, push access. `--fix`
without push access runs as if absent (no `simplify`, one review, verdict-only
close-out); say so up front.

## Simplify (`--fix` only)

Once, before cycle 1, run the `code-cleanup` skill on the PR diff against its
base (or the path), passing the scope statement. If that skill is unavailable,
do a local pass for leftovers, reuse, clarity, and appropriate layering
without changing behavior. This skill is the caller and owns the validation
below. The rest of this skill calls this pass `simplify`.

1. Choose the applicable checks from the repository's own validation
   instructions and the focused validation guidance in `address-review` Phase
   5, then run them quietly: use the tools' quiet flags or concise reporters,
   redirect output to a scratch file, and read only the failures and the
   summary line. Every validation run in this skill, the fix rounds' included,
   is quiet. Revert any change that turns a check red; don't patch it.
2. Commit the surviving cleanup separately (`refactor:`) and push. Cycle 1
   starts from that commit.

## The six angle-groups

Defined in [angle-groups.md](references/angle-groups.md): A Style & Hygiene,
B Design & Reuse, C Runtime Safety & Observability, D Test Quality, E Edge-Case
Flow Analysis, F Logical Bugs. Every finding has one owning group. Each worker
reads the file's intro and only its own group's section.

## Distribution

Read [distribution.md](references/distribution.md) before assigning review
work. It defines the cycle digest, the reviewer briefs, the evidence each role
returns, and who may publish.

## Comment bar

A comment states what the code does and the concrete consequence, and nothing
visible from the line itself. Prefix it by severity:

- `issue:` — a real defect, or a Test Quality or Runtime Safety violation.
- `nit:` — style, hygiene, or reuse; non-blocking.
- `suggestion:` — worth considering.

A finding that recurs across files is **one** comment naming the other
`file:line` sites. A skeptic finding marked `out_of_scope` is prefixed
`issue (out of scope):`, says in one sentence why it is outside the scope, and
never blocks.

## Posting mechanics

After verifying findings, follow [publishing.md](references/publishing.md) to
publish one review at the exact head and resolve any new no-fix records.

## Fixing

After posting, run `address-review` as a separate verification and fix stage,
preferably in a resumable worker. Keep its handle and the phase result. If it
cannot be resumed, pass that result to a new worker, or continue serially and
disclose the limitation. The coordinator does not override the stage's
verified verdicts. Workers return user decisions to the coordinator, which
checks existing authorization, asks only for a missing decision, and relays
the answer.

Skip this stage when there is no unresolved feedback, no out-of-scope finding,
and either no `--fix` or no findings. Under `--fix` that cycle is converged.

1. **Package the batch** as numbered items (`group`, `file`, `line`,
   `severity`, `body`, `fix_note`, `proof`, its thread), with the scope
   statement:
   - every **unresolved** digest item, with its thread, author, and whole
     discussion;
   - every out-of-scope finding this review posted, marked proven out of
     scope;
   - under `--fix` only, this review's other findings. Without `--fix` they
     are left as posted.

   This review's in-scope findings are in scope by construction. Existing
   feedback goes through `address-review`'s scope gate (fix now, follow-up
   issue, or drop, asking the user once). Out-of-scope findings go through the
   same gate, where the user is offered only fix now or a follow-up issue.
   Without `--fix`, fix now leaves the thread open as the record.
2. **Verify (its Phase 2), by tier.** Each item gets a verdict (CONFIRMED,
   PARTIALLY RIGHT, WRONG, or NOT WORTH IT). This review's own findings were
   already verified at the head SHA by their group or the skeptic, so tell the
   stage to verify them no deeper than their tier:
   - **E/F findings** — re-run the attached `proof`. A proof that no longer
     reproduces makes the finding WRONG. Re-check reachability only if commits
     since the proof touched its caller chain.
   - **A–D `issue:`** — full verification against the real code.
   - **A–D `nit:` / `suggestion:`** — confirm the cited line still matches
     the quoted code at head; verdict CONFIRMED.
   - **Existing feedback** — full verification, always.
3. **Pause after its Phase 3, then always send the decision.** Under `--fix`
   the first pause is never the end of the run: enter the verified items in
   the ledger and decide per [cycles.md](references/cycles.md). Without
   `--fix` there is no ledger and no decision. Give the stage exactly one of:
   - **Fix** (`--fix`, continuing or converged, in every cycle including the
     last) → its Phase 4. When converged it fixes only hygiene findings.
     Wait for its verified diff and proposed thread replies.
   - **Verdict-only close-out** (no `--fix`, or not converging) → its
     verdict-only mode: no code changes, and unfixed CONFIRMED and PARTIALLY
     RIGHT threads stay open as the record. The report lists them.
4. **Fix (its Phases 4–5).** Root-cause plans (items that share a root cause
   share one fix), implementation, a simplify pass over the fix diff, and the
   applicable validation checks. Scope
   each fix round's checks to what that round affects; a new cycle is not a
   reason to rerun a broad suite. A failing-test proof must turn green. A
   repro must stop reproducing and gets a regression test when feasible. Its
   architectural-change gate applies. The coordinator reviews the result,
   commits, and pushes before closing any fixed thread.
5. **Close the loop (its Phase 6).** The coordinator publishes the verified
   verdicts and resolves the fixed and declined threads. A confirmed defect
   whose fix was not published stays open, in verdict-only mode too.

## Cycles

With `--fix`, read [cycles.md](references/cycles.md) before the first cycle.
It defines the ledger, the convergence decision, the cap, and the design
escalation. Without `--fix`, run one cycle.

## Cleanup

Runs last on every exit path (normal end, converged, capped, halted, user
stop, error), before the final report. Follow the runtime guide to stop this
run's tracked workers and background processes and confirm they stopped. Never
wait indefinitely on a silent worker; report incomplete work and anything that
could not be stopped. Delete this run's `pr-<n>-cycle-<k>.diff` files.

## Final report

Short, with no restated comment bodies and no process narration:

- PR link; the scope statement, plus any scope mismatch or missing-issue
  note.
- Goal and owning-layer assessment, its evidence, and any unresolved design
  decision. Lead with this when the approach needs rethinking.
- Preflight signals: failing CI, added test skips, and any review-history
  signal with its files.
- Comment counts by group and severity, totalled across cycles.
- Existing feedback handled: item count with verdict counts.
- Out-of-scope findings, one `file:line` each: fixed now, left open, or
  deferred with the issue link.
- No-fix records: how many were posted, and how many closed records were
  skipped.
- With `--fix`: what `simplify` changed; items fixed and items declined.
- Each thread left open by a verdict-only close-out, one `file:line` each.
- Cycles run and how they ended: converged (with the last cycle's hygiene
  fixes unreviewed), capped (last fixes unreviewed), or not converging, with
  the signal and the user's decision. On non-convergence, lead with the design
  review and note the open threads.
- The last cycle's Edge-Case coverage map `not examined` flows, one line
  each.
- Hypotheses the skeptic did not pursue as rare and of small consequence, one
  line each.
- Any worker or process that cleanup could not stop, or had to stop because
  it went silent.
- If the PR was already merged, one line saying so.
