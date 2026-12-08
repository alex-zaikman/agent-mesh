# Plan content and scope

Write the draft to the plan file. If Phase 0 kept a prior plan, start from it:
keep what Phase 1 still confirms, fix or drop what is stale, extend what it
missed, and drop its Implementation Prompt; Phase 8 writes a new one from the
final plan. Where a decision still waits on the user (Phases 3 and 4), the
draft uses the option you recommend and lists the other under Alternatives
considered. Phase 7 asks.

Sections, in order, each short. "n/a" is fine where one doesn't apply:

1. **Problem:** for a defect, the root cause in one sentence; for other work,
   the intended outcome and its constraints. Then the chosen level (local fix
   or architectural adjustment), the owning layer, and why.
2. **Goals and non-goals:** what the change must achieve, and reasonable
   things it deliberately won't do, including deferred follow-ups.
3. **Scenarios:** concrete "given / when / then" lines for the main flow, the
   edge and failure cases, and nearby behavior that must stay unchanged. Each
   names who or what triggers it (a user, an API caller, another service, a
   CLI call) and what they observe, not which function runs.
4. **Approach:** the design, the files it touches, and the outside option
   chosen in Phase 4 with the sources it rests on. A library capability that
   only running it can confirm is stated here as unconfirmed, with the call
   that confirms it.
5. **Alternatives considered:** doing nothing, the symptom patch the issue
   implies, and one or two real alternatives, each with the reason it lost.
6. **Compatibility:** every public symbol, config field, default, and wire
   shape the change touches; whether each change breaks callers, the
   versioning impact, and the deprecation path.
7. **Cross-cutting:** one line each, where relevant, for security, logging and
   observability, running cost, concurrency and ordering, and behavior across
   the supported platforms.
8. **Test plan:** at least one test per scenario, at the lowest level that
   exercises it for real.
9. **Design validation:** the final scenario matrix from
   [scenario-validation.md](scenario-validation.md): expected outcomes,
   sourced design traces, verdicts, and remaining implementation checks.
   Distinguish walkthroughs from executed evidence and state non-blocking
   limitations.
10. **Definition of done:** automated checks as exact commands, taken from the
    repository's own validation instructions, and relevant manual checks, each
    with its expected result. Include the repository's pull request rules.
    Approval of this plan is not proof that implementation or testing is
    complete.

Design rules:

- The smallest solution that removes the root cause, at the level Phase 3
  chose. No speculative abstraction, and no designing for a hypothetical
  future issue.
- One named constant, enumeration, or helper per concept; no magic values.
- Fit the surrounding code's idiom and the `code-conventions` skill.

Test rules:

- Follow the `test-conventions` skill. Test behavior that can break, not
  defaults or implementation trivia. A test that would still pass under a
  symptom-level patch does not cover the root cause.
- Use the lowest boundary that preserves the behavior under test. Plan
  end-to-end coverage only when a material scenario needs it to prove the
  behavior, and reuse the project's existing end-to-end tooling.
- A missing helper, fixture, seam, or local peer is its own step, before the
  step that uses it. Never plan an empty mock in place of a real boundary.

Scope rules:

- Everything traces back to the issue's problem, its acceptance criteria, or
  the root cause behind them.
- Out of scope but important: record it as a proposed addition or follow-up,
  with its impact and rationale. Get the user's decision before adding it to
  the plan, even if the fix is small.
