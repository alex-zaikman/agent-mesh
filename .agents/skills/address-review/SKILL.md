---
name: address-review
description: Handle supplied code-review feedback, pasted findings, or a PR review link. Verify each claim, reject unsupported findings, fix confirmed in-scope root causes, and answer the review threads. Use for "address this review" or "assess and fix these findings"; use pr-review to review code from scratch.
compatibility: Requires git and the GitHub CLI (gh) for pull requests. Linked and follow-up issues use GitHub Issues, another tracker the user names, or local Markdown files. Uses the code-conventions and test-conventions skills as the project rules it checks findings against, and the code-cleanup skill on its fixes when it is installed.
---

# Address a Review

Read [workflow-runtime.md](references/workflow-runtime.md) for available tools,
delegation, and existing authorization. When called as a worker, return every
remote action (pushes, replies, thread resolutions) to the coordinator.

The user provides a code review. Do not implement it as given: **assess it,
verify it, and fix only what deserves fixing, at the root cause.**

A review is a set of claims by a fallible reviewer, not a task list. Verify
before implementing. Restate each claim, check the code, and answer with
evidence, without defensiveness or performative agreement ("You're absolutely
right!").

## Phase 1 — Intake

1. Collect the review. If it lives on a PR (a link, a number, or "the review
   on my PR"), fetch it per "Fetching a PR review" below. Otherwise use the
   pasted text.
2. Split it into numbered findings: one claim, one finding, even where the
   review bundles them. A PR finding keeps the thread or comment it came from,
   so Phase 6 can answer it. A comment that asks a question is answered in
   Phase 6, with no code change unless the answer uncovers a defect.
3. For each finding, record the claimed defect, the file and line, and the
   reviewer's suggested fix, if any. The suggestion is a hint, not the plan.
4. Identify the code under review (the current diff, a branch, a PR, specific
   files). If that is ambiguous, ask before proceeding.
5. Read the linked issue, found per
   [issue-tracker.md](references/issue-tracker.md), with its acceptance
   criteria and any plan it links. Read the PR title and description
   and `git diff <base>...HEAD --stat` against the PR's base branch. The issue
   says what the task is meant to do; the PR description says what this PR
   claims to do.
6. State the task's scope in one sentence. Phase 3 measures every finding
   against it. If the sources yield no scope, ask the user; do not assume the
   whole repository is in scope. While reading, check:
   - **Description freshness**: does the PR description still match the diff,
     or has the scope grown or shrunk since it was written?
   - **Issue coverage**: does the diff address the issue's stated problem and
     acceptance criteria, or drift from them?

   A mismatch is context for the PR's reviewer, not a finding to fix. Note it
   in the Phase 7 report and do not block on it.

### Fetching a PR review

- Prepare the workspace per [pr-workspace.md](references/pr-workspace.md):
  the right repository, the PR head checked out and in sync, and whether fixes
  can be pushed. Without push access, run in verdict-only mode.
- Fetch the feedback per [pr-feedback.md](references/pr-feedback.md): thread
  pagination, findings outside threads, settled items, and no-fix records.
  Keep the whole discussion with each finding when assigning verdicts.

### Verdict-only mode

Use it when fixes cannot be pushed, or when a caller asks for a verdict-only
close-out. Make no code changes: skip Phases 4–5 and run Phase 6 with verdicts
alone.

- Reply on every thread with its verdict.
- Resolve the WRONG, NOT WORTH IT, deferred, dropped, and answered-question
  threads.
- Leave every other CONFIRMED and PARTIALLY RIGHT thread open. The reply states the
  verdict and the proposed fix, and the open thread is the record that the fix
  is not done.

### Called with structured findings

When another skill (for example `pr-review`) hands over numbered findings with
a scope statement:

- Reuse that statement. Skip Phase 1 steps 5–6 and their Phase 7 check.
- Verify a finding that carries a `proof` by re-running the proof, not by
  re-deriving the failure. Re-check its reachability only if commits since the
  proof touched the caller chain.
- The caller may mark its own findings as already verified at the head SHA and
  name a lighter tier (for example, confirm the cited line still matches). Do
  exactly that and no more. Feedback from anyone else always gets full
  verification.
- A finding the caller marks proven out of scope is real: the Phase 3 decision
  gate offers a follow-up issue or fix now, never drop.
- Findings that carry a PR thread are closed in Phase 6 like any other.
- If the caller asks to pause after Phase 3, stop there and return each
  finding's verdict. Continue from Phase 4, or switch to verdict-only mode,
  only when the caller says which.

## Phase 2 — Verify every finding against the real code

Verify against the code itself, never the review's excerpts: reviewers quote
stale or truncated snippets. For each finding:

- Read the code it targets and enough context (callers, tests, the module's
  conventions) to judge it.
- For a claimed bug, construct the concrete failure scenario: which input or
  state makes it go wrong? Prove it with a quick script, a failing test, or a
  live probe when that is cheap. A bug with no failure scenario is not
  confirmed.
- Check whether the code already handles the case: a guard elsewhere, an
  invariant the caller upholds, an existing test.
- Independent findings may be verified by parallel workers. Scrutinize their
  reports before accepting them.

Give each finding a verdict:

| Verdict | Meaning |
|---|---|
| **CONFIRMED** | A real defect with a stated failure scenario, reproduced where possible |
| **PARTIALLY RIGHT** | The reviewer noticed something real but misdiagnosed it; record the actual problem |
| **WRONG** | The claim does not hold against the code; record the evidence |
| **NOT WORTH IT** | True but irrelevant: taste only, a dead path, or cost above benefit |

## Phase 3 — Relevance and scope gate

Two questions: does the finding matter, and is it in the task's scope?

### Does it matter

Only CONFIRMED and PARTIALLY RIGHT findings that matter go on to fixing. A
finding matters when it causes user-visible breakage, data corruption, security
exposure, or a real maintenance trap, or when it violates a project rule. The
project rules are the repository's own instructions and the `code-conventions`
and `test-conventions` skills: for example duplicated logic, magic literals,
narrating comments, and tests that assert plumbing or assumptions, patch
internals, wait out wall-clock grace, branch on scenario inside the test, or
treat line coverage as branch coverage. Filter out:

- Pedantry, and taste that conflicts with the project's conventions. The
  codebase's existing idiom wins over the reviewer's preference.
- Hypotheticals that no real caller, event source, or input can reach.
- Suggestions that would fit the code worse, even if locally "cleaner".

Everything WRONG, NOT WORTH IT, or filtered out here is **rejected**: push
back with technical reasoning in the report and, for a PR review, in the thread
reply. A rejection is a valid outcome of this skill, not a failure.

### Is it in scope

**In scope** = the diff introduced it, changed it, or made it newly reachable
or newly wrong, or the issue's acceptance criteria require it and the diff
falls short. Proximity isn't scope: a pre-existing issue near a touched line
that the diff didn't create or affect is out of scope.

A **small** fix is localized, fits files the diff already touches, changes no
API or design contract, and is guarded by an existing test or one small new
one. Anything else is **large**.

- In scope → Phase 4.
- Out of scope and small, on lines the diff touched → fix it, and mark it in
  the report as an out-of-scope extra so the PR's reviewer knows why it is in
  the diff.
- Any other out-of-scope finding → the decision gate below. A follow-up issue
  is often right: the finding is real, but the PR stays focused on its own
  issue.

Never expand the task's scope or drop a real finding without saying so.

### Decision gate — out of scope

Ask once, covering every out-of-scope finding not already authorized. Give
each one line (the defect, its failure scenario, why it is out of scope) and
three options: open a follow-up issue (recommended unless the fix is
trivial), fix now and accept the PR growth, or drop. A dropped finding keeps
its reason for the reply and the report.

For each issue chosen, do the Phase 4 root-cause thinking first: an issue that
only restates the reviewer's wording has no value. Then **draft, confirm,
create**. The draft carries the failure scenario, `file:line`, the fix you
would have written, why it was out of scope, and a link to the branch or PR,
with proposed labels. On the user's OK, file it per
[issue-tracker.md](references/issue-tracker.md) and report its URL or path.

The follow-up's issue number belongs in the report, the PR description (Phase
6 adds it), and the Phase 6 reply, never in a code comment or `TODO`.

## Phase 4 — Plan root-cause fixes

For each surviving finding, plan the fix at the root cause:

- Fix the design, don't work around it. If the defect exists because a
  component's design is wrong, change the design. Do not add a special case,
  flag, wrapper, or catch block at the call site.
- Prefer the fix that deletes or simplifies over the one that adds. If the
  root-cause fix differs from the reviewer's suggestion, take the root-cause
  fix and say why.
- One change per root cause: three findings that share a root cause get one
  fix, not three patches.
- Match the surrounding code's idiom, naming, and structure.
- Decide how each fix will be verified: an existing test, a new test that
  fails before and passes after (preferred for confirmed bugs), or a live
  probe.

A fix judged small in Phase 3 that proves large once planned goes back through
the decision gate.

If a planned fix is architecturally significant (it changes a public API or a
design contract, or crosses module boundaries in a new way), present the plan
and get the user's confirmation before implementing. Routine fixes proceed
without asking.

## Phase 5 — Fix and verify

1. Implement the planned fixes, root cause first.
2. For each CONFIRMED or PARTIALLY RIGHT bug, add the regression test: it
   fails on the old code and passes on the new.
3. Clean up the fixes. Run the `code-cleanup` skill as its caller, on the fix
   diff only: the lines these fixes changed, not the rest of the PR. If that
   skill is unavailable, re-read the fix diff yourself for leftovers and
   missed reuse. The pass must not change behavior or widen the diff; step 4's
   checks validate it.
4. Choose local checks from the repository's own validation instructions,
   by the behavior and code the fix can affect:
   - A localized fix: its proof or regression test, and the tests for the
     changed behavior in each affected test module or package. A caller's
     fix loop is not by itself a reason to run the full suite.
   - A fix that crosses concerns: tests for each affected concern, expanded to
     the affected packages and callers.
   - Lint, format, and type checks on changed files and affected callers,
     broadened when the change crosses packages or changes a shared or public
     contract.
   - The repository's full validation, with any boundary-specific checks,
     when its instructions require it for the change (a shared or public
     contract, dependencies, packaging, broad refactors) or when focused
     checks expose a related failure.
   - In later fix rounds, rerun the regression tests and checks the new edits
     affect. Carry earlier results forward only when those edits cannot
     invalidate them, and record the scope and the commit or diff they cover.

   CI remains the required broad validation for merging; focused local checks
   do not waive it. Prose-only edits need no unit suite. Executable helpers
   are code and need behavioral checks. Run checks quietly, and report each as
   passed, failed, blocked, or not run.
5. Re-check each fixed finding against its original failure scenario. If the
   fixes materially change the design, scope, or tested behavior, check the PR
   again against the repository's own rules for marking a PR ready before any
   authorized draft-to-ready transition.
6. For a PR review, commit the fixes on the PR branch following the
   repository's commit message rules, then push. A worker returns its verified
   diff and proposed replies for the coordinator to commit and publish. Every
   "fixed" reply cites the published commit that holds the fix, so if a check
   or the push fails, stop and report; do not start Phase 6.

## Phase 6 — Close the loop on the PR (PR reviews only)

Answer every finding where the reviewer left it. Resolve a thread once its fix
is published, or once the finding is rejected, deferred, dropped, or answered.
A CONFIRMED or PARTIALLY RIGHT defect without a published fix stays open.

- Re-fetch thread state first and skip any thread someone resolved meanwhile.
- **Reply** once per thread, covering every finding from it, with the
  `addPullRequestReviewThreadReply` GraphQL mutation (the thread `id`). Keep
  it short and factual:
  - fixed → what changed and the commit SHA;
  - rejected → the verdict and the evidence;
  - deferred → "real, but out of scope for <scope sentence>; tracked in <link>";
  - dropped → that it is real but out of scope, and why it won't be done;
  - confirmed but unfixed → the verdict and the proposed fix; leave the thread
    open;
  - a question → its answer.
- **Resolve** eligible threads with the `resolveReviewThread` GraphQL mutation.
- A finding from a review body or a top-level comment has no thread. Answer it
  in one top-level PR comment that quotes or links each finding.
- If any finding was deferred, add its follow-up link to the PR description
  (`gh pr edit --body`), keeping the repository's PR description format.

## Phase 7 — Report

End with a table, one row per finding:

- **verdict**;
- **scope**: in scope, out of scope and fixed, out of scope and deferred (with
  the issue link), or out of scope and dropped;
- **action**: fixed, rejected (why), deferred, dropped (why), proposed but
  unfixed, or answered (for a question).

Follow it with a short summary of what changed and how it was verified. For a
PR review, state the pushed commits, the threads resolved, and the threads
left open with unfixed defects. List actionable findings that had no thread
separately; they have no resolved state.

A deferred finding is filed, not fixed; say so. State failed checks, skipped
items, and rejected findings plainly.

Include the Phase 1 step 6 check: whether the PR description is stale and
whether the diff addresses the linked issue.
