---
name: code-cleanup
description: Clean up changed code without changing behavior. Removes leftovers such as debug output and unused code, reuses what already exists, and fixes needless indirection, redundant work, and misplaced logic. Use for a cleanup or simplify pass over a diff, pull request, branch, or path in any repository. Not for bug hunting or feature work.
---

# Code Cleanup

A quality-only pass that leaves changed code plainer, with behavior unchanged.
Apply verified improvements directly. Do not hunt for bugs, change behavior,
or add features; those belong to a separate review.

The rules it applies are the
[core conventions](references/core-conventions.md). Read them before looking
for candidates. Where the `code-conventions` and `test-conventions` skills are
installed, also read their flavor for the language in the diff.

Every applied change must do one of four things: remove something the change
does not need, reuse something that already exists, make the structure plainer
(fewer branches, layers, or repeated work), or move logic to the module that
owns it. Renaming or restyling working code for taste is none of these and is
not applied. Fewer lines is not the goal: an edit that makes code shorter but
denser is not applied either. A pass that finds nothing to change is a valid
result: say so and edit nothing.

## Scope and repository context

1. Read the repository's own instructions (for example `AGENTS.md`),
   contribution guidance, and package-level rules. Inspect manifests, task
   runners, formatter, linter, and type-checker configuration, and CI to find
   the established conventions and validation commands. Use the repository's
   language, tools, supported versions, and idioms; do not impose another
   project's rules.
2. Inspect the working tree before editing. By default, review the branch diff
   against the verified base (`git diff <base>...HEAD`) plus staged and
   unstaged changes (`git diff --cached`, `git diff`). Take the base from the
   repository's default branch. Include relevant untracked source files, which
   these diffs omit. If no reliable base exists, state the scope that is
   available rather than guessing.
3. Honor an explicit target: resolve a pull request's actual base and head,
   compare a named branch against its established base, or restrict the diff
   to the supplied paths. Do not mix unrelated working-tree changes into a
   pull request or branch target. If the target is not checked out, edit in an
   isolated checkout. A path alone filters the changed code, unless the user
   asks for the whole file. If nothing in scope changed, report that and stop.
4. Review only changed lines and the code they directly touch. Search
   elsewhere to verify reuse or ownership, but do not refactor unrelated code
   nearby. Preserve the user's edits and staged state: do not reset, discard,
   or stage changes.
5. Before editing a file, read it in full, in chunks if necessary. Match its
   style, naming, comment density, and idioms. Do not hand-edit generated or
   vendored output; change its source and use the established generation
   workflow.

## What must not change

Behavior is more than what the tests check. Passing tests are required and
are not proof: a rewrite can pass them and still behave differently. For each
edit, compare the old and the new code on every point below: read both, and
where reading does not settle it, run both on the same inputs from a scratch
script kept out of the repository. If you cannot show they are equal, skip the
edit.

- **Results** for every input, including empty, missing, zero, and boundary
  values.
- **Errors:** which ones are raised, their types and messages, and which are
  caught.
- **Effects and their order:** writes, calls to other systems, events, and
  output that something else reads.
- **Checks:** every assertion, validation, and raised error stays as strong
  as it was. A check that looks redundant is reported, not removed.
- **Evaluation:** short-circuiting, laziness, mutation versus copy, the order
  of results, concurrency, cancellation, and timing.
- **Names others depend on:** public signatures and defaults, and names
  reached without a visible reference, through a framework, reflection,
  serialization, configuration, or an export.

## Five angles

Each angle applies one part of the core conventions, named in its heading.
The bullets add only what is specific to a cleanup pass.

### Leftovers (core: "Before finishing")

- Remove the leftovers the diff added or caused. Before deleting something as
  unused, search the whole repository for its name, including strings,
  configuration, templates, and tests, and check "Names others depend on".
- Revert accidental edits: whitespace-only or formatting churn in lines the
  change did not need to touch, and local or generated files the diff added
  of a kind the repository does not otherwise track.
- What looks unrelated or unneeded but deliberate is not yours to remove:
  a change outside the diff's purpose, or a function only its own test
  calls. Report it.

### Reuse (core: "One definition per concept")

- For each function, constant, and type the diff adds, search for an existing
  one that does the same thing. Search by behavior, not only by name: the
  usual miss is the same logic rewritten under a different name. Replace the
  new copy only when the two match on every point of "What must not change".
- When a meaningful literal, policy, or block appears in two or more places,
  the diff included, give that concept one named definition and use it at the
  affected sites.
- Do not add cross-layer coupling to remove repeated text.

### Simplification (core: "Simplicity", "Intent", "Comments")

- Remove needless indirection the diff added: forwarding wrappers, single-use
  abstractions, dead internal parameters, and options no caller uses. Keep
  abstractions that express intent or enforce a real boundary, and preserve
  public signatures and extension points.
- Flatten control flow, and compute the varying part once instead of
  duplicating a call across branches. Extract an intent-named function only
  when it makes the flow simpler to follow.
- Delete comments that restate the code or narrate its history. Keep the
  non-obvious why, invariants, and required legal or tooling comments. Follow
  the repository's policy on issue references, and keep useful context about
  an external workaround.

### Efficiency (core: "Simplicity", work done once)

- Remove clearly redundant work: repeated lookups or computations, unnecessary
  copies, a call per item where one covers the batch, and re-parsing. Avoid
  speculative caching and micro-optimizations.
- Parallelize independent work only when ordering, error propagation,
  cancellation, resource use, and external limits stay compatible with the
  existing contract. If equivalence is uncertain, skip it.
- When a change relies on a dependency's behavior, verify it in the installed
  source and primary documentation. Do not infer a capability from a name or
  from another version's API.

### Altitude (core: "Ownership and boundaries")

- Relocate only what the changed code requires, with interfaces and behavior
  stable. Do not rewrite code in the same edit that moves it.
- Tests assert a readable projection of observable behavior, not
  implementation trivia. Reuse meaningful fixtures and real runnable
  boundaries instead of unnecessary mocks.
- Remove tautological tests that cannot detect a real regression. An assertion
  on a default or a constant is not a tautology when it pins an external
  contract. Preserve meaningful coverage and supported-platform behavior.

## Process and validation

Before editing, run the checks that cover the changed code and record the
result. That baseline separates failures that were already there from yours.

1. Gather candidates from all five angles. Independent analysis may run in
   parallel workers where available and allowed; keep the edits with one
   owner.
2. Verify every candidate against the actual code, callers, tests, and
   repository rules. Drop speculative findings, style preferences with no
   concrete readability or maintenance benefit, and anything that fails "What
   must not change". A bug noticed in passing stays unchanged: note it
   separately and do not turn the pass into a bug hunt.
3. Apply the surviving fixes as minimal, focused edits, one transformation per
   edit. Do not introduce a dependency or a broad architectural migration.
   Skip any change whose safety cannot be established within this scope: if no
   test, type check, or compiler would notice the change breaking, apply it
   only when it is mechanical, meaning old and new are equal by construction,
   such as deleting an unused import or replacing a literal with a constant of
   the same value.
4. Re-read the final diff for duplication, clarity, scope creep, and preserved
   behavior. Check that neither formatting nor the checks themselves changed
   unrelated files.
5. Run the repository's established format, lint, type-check, and test
   commands, plus a build when it is part of the normal verification. Use its
   package manager, lockfile, and supported toolchain; do not hard-code
   commands from another stack. Scope auto-formatting to touched files where
   supported. Run the relevant tests and every mandatory repository check; do
   not replace a required suite with a focused run without saying so.
6. Fix failures this pass introduced and rerun the affected checks until they
   pass. For a pre-existing failure or an unavailable prerequisite, report the
   failing command, concise failure output, and the limitation. Do not expand
   into unrelated repairs, weaken assertions, disable checks, or skip coverage
   to get a passing run.
7. Do not commit, push, or publish unless explicitly asked. When asked to
   commit, give the cleanup its own commit, apart from behavior changes, so it
   can be reviewed and reverted alone.

## Called by another skill

When a caller such as `pr-review` or `address-review` hands over a diff and
owns validation:

- Work on that diff only, and skip the baseline and steps 5–6: the caller runs
  the checks and reverts whatever fails them.
- Still verify every candidate (step 2) and re-read the result (step 4).
- On a fix diff, the Leftovers and Reuse angles are usually all that applies.
  Do not restructure a fix the caller has already verified.
- Return the report; leave commits and pushes to the caller.

## Report

Keep it terse:

- **Applied changes:** `file:line | angle | what changed | what it removes or
  reuses`, with final line numbers, or the path alone for a whole file. A
  reuse names the existing symbol and its path. Say so directly if there were
  none.
- **Skipped findings:** a short list with one-line reasons, or `None`.
- **Validation:** the commands run and each check's status (passed, failed,
  not run, or not applicable), with concise failure output and the reason for
  anything not run.
