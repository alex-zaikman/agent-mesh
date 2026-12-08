---
name: test-conventions
description: Test conventions and coverage assessment, with language flavors for Python (pytest), TypeScript (Vitest), and Rust. Use when writing, extending, or reviewing any test, when assessing whether changed behavior is adequately covered, or when checking that tests validate meaningful outcomes and realistic flows. Also use when a test asserts internals, patches private names, sleeps, depends on run order, branches on scenario inside the test, skips an operating system, or reports line coverage instead of complementary branches.
---

# Test conventions

These are defaults. The repository's own instructions, test configuration, and
established style take precedence wherever they differ.

The `code-conventions` skill still applies to test code: single source of
truth, intent-named helpers, and no mixed-concern files. This skill is the
extra bar for tests.

Read the reference for the language being tested, in addition to this file:

| Language | Reference |
|---|---|
| Python (pytest) | [references/python.md](references/python.md) |
| TypeScript (Vitest) | [references/typescript.md](references/typescript.md) |
| Rust | [references/rust.md](references/rust.md) |

For any other language, apply the rules below with that language's test tools.

## Before writing

Do this before the first line of test code:

1. **Name the decisions** the change owns and each one's reachable outcomes,
   including the complementary pairs ([coverage](#coverage-is-outcomes-not-lines)).
2. **Find what exists.** Search for a test that already covers the behavior and
   extend or parametrize it rather than duplicating it. Reuse the nearest
   fixtures, shared doubles, fakes the project ships, and shared helper
   modules.
3. **Pick the boundary.** Decide which real components the test drives and
   where the single double sits ([real boundary](#drive-the-real-boundary-inject-dont-patch)).
4. **Decide what correct looks like** before running the code.

## Before finishing

Reread the test diff against this list. Report each item as held or not
applicable, and fix what does not hold.

- [ ] Every claimed decision outcome maps to a named test; unexamined outcomes
      are reported.
- [ ] Assertions compare the whole observable outcome; no popped or filtered
      fields.
- [ ] One claim per test and no in-test branching; variations are table-driven.
- [ ] Behavior under test runs for real; doubles sit at external boundaries,
      and nothing patches a repo-owned name except a documented nondeterminism
      pin.
- [ ] No sleeps or elapsed wall time as proof; deadlines use a controlled clock.
- [ ] Passes alone, in any order, and in parallel; no shared mutable state, no
      live network, every started task awaited or cancelled.
- [ ] Runs on every supported operating system without a skip.
- [ ] A bug fix has a test that fails before it.

## Coverage is outcomes, not lines

Assess the relevant existing tests whenever behavior changes or coverage is
reviewed, even if the diff adds no tests. A green suite, a test count, or a
coverage percentage alone does not establish adequate coverage. Preserve any
existing coverage floors.

Map each decision the change owns onto the tests that prove it: a dispatch on
one value, a condition that chooses an outcome, an operating-system-specific
path, a wait that can find work pending or done. For every such decision:

1. Name the reachable outcomes (succeed, fail closed, ignore, retry, one
   operating system versus another).
2. Name the test that proves each as an observable sequence, not as a line that
   executed.
3. Treat complementary pairs as separate scenarios. Proving one side does not
   prove the other: a queue at its limit versus over it; a callback that
   finishes before the wait versus one still running; a result that arrives
   before its acknowledgement versus after it.
4. Report remaining unexamined outcomes explicitly. A property-based or
   model-based test covers generated sequences of its own step alphabet, not
   branches those steps never take.

Prioritize consequential behavior, changed branches, and regressions over a
numeric target. Do not add every case to every change; select scenarios the
actual feature can reach.

For each test, name the plausible bug it would catch. Assert the observable
outcome and relevant side effects. A test that only checks that a mock was
called, or that nothing raised, may leave the real behavior unverified.

Exercise complex flows as realistic sequences, not just isolated steps. Where
relevant, cover follow-up requests, failure and recovery, cancellation, restart
and state restore, reconnection, concurrency, permission checks, and cleanup.

At a validation boundary, test rejected values and then successful use after
the rejection. An error assertion alone can miss state damage. Cover numeric
limits and non-finite numbers where they apply.

Extend useful existing tests before duplicating them. Do not silently expand
the task or launch unrelated suites.

## Assertions show intent, not plumbing or assumptions

Tests must be declarative and intent-revealing, not a transcript of the
implementation. Assert on a readable projection of the observable outcome, the
thing the test is about, never on raw internals or on a side effect
that only implies the real answer.

- Compare a readable projection, such as a list of named steps, with the
  expected list, rather than a hand-rolled loop that pulls one field out of
  each raw record.
- Assert the recorded log level directly, rather than inferring it from
  whether two separate capture windows came back empty.
- Use a named helper, rather than reading a private field or counting an
  internal event as a proxy for "this happened twice".
- Overload a queue with `LIMIT + 1` items, rather than occupancy arithmetic
  that restates the queue's internals.

If writing the assertion requires re-deriving *how* the code decided something,
the test is checking the wrong thing. Assert the decision itself.

Compare the whole expected value, not a cleaned-up copy. Do not pop, extract,
or skip unpredictable fields before comparing. When the test already controls
the value (a fake peer, a fixture, a controlled clock), make the expectation
exact. Otherwise put a wildcard matcher on that one field inside the full
comparison and keep every other field exact. Do not add product seams only to
make a value predictable.

Do not assert an assumption the test does not own: an empty-collection check
beside a claim about something else, a tautology, or "nothing else happened"
next to the real claim. If the assertion would still pass after inverting the
behavior on an axis the test does not claim, it is noise, not coverage.

Test behavior that can break. Do not write tests that
restate definitions, such as asserting that defaults equal themselves or
echoing a constant, or that otherwise cannot fail for a real reason.

Decide what correct looks like before running the code, then assert that. Never
bend an assertion to match whatever the code currently produces.

## One claim per test, no in-test branching

One test, one claim, and each test name reads as its claim. Use the test
framework's table or parametrize mechanism so each row's assertion *is* the
claim, rather than duplicate tests or a loop over cases inside one test. A long
test that branches on the scenario or returns early on one operating system is
several tests hiding in one function; split them.

Use a compound flow when the interaction between its phases is the claim, for
example cancellation, then cleanup, then a clean follow-up. Keep those
phases visible in the test. Split independent invariants. Extract resource
lifecycle to shorten setup, not scenario actions and assertions.

A closed vocabulary keeps one definition that the fake, the product, and the
assertion all reference; a hard-coded `"complete"` in a test is a second copy.
Shared input tables and generators, not ad hoc literals, supply varied input
data.

## Drive the real boundary; inject, don't patch

Drive the real entry point and interacting components at the lowest level that
preserves the behavior under test. Use realistic peers or fakes at external
boundaries; do not mock away the interaction whose correctness the test claims
to prove. Build a missing fixture or peer when a material scenario needs one.

- Do not double repo-owned code whose behavior the test claims. Use the fakes
  the project ships or, when a real dependency is too heavy, an in-memory fake
  with working behavior (it stores what it is given and answers from that
  state), not a stub that returns canned values.
- A public seam is the test hook: a constructor-injected factory, or a public
  timeout of `0` meaning "check now, no grace". Patching a private name, a
  private constant, or a standard-library spawn function is not.
- A mock belongs at an external boundary, on a client the unit *takes*. It is
  not a stand-in for the unit under test, and the test then does not count as
  coverage of what the mock replaced. Mock calls alone rarely prove delivery,
  durable state, cancellation, or resource release.
- When repo-owned randomness or timing has no seam, fix its value in one
  named, documented fixture that suites opt into.
- Do not use suite-wide automatic fixtures to replace product clients or bypass
  startup validation. Confine deliberate failure doubles to the tests that need
  them.
- Double HTTP at the transport, with a mock that fails the test on an
  unexpected request and on a registered response that was never requested.
- Live end-to-end tooling is for needed live coverage, not a mandatory layer
  for every test.

## Test helpers and peers

- Use fixtures or scoped resource managers for resource acquisition and
  confirmed cleanup, including failed or cancelled startup.
- Keep scenario actions and outcome assertions visible in tests. Helpers may
  share mechanics and named assertions; they must not choose a scenario's
  expected outcome or hide its sequence.
- Do not create a subclass for each payload, event, callback, or expected
  response. Drive simple inputs and callbacks explicitly in the test. Retain
  stateful doubles only for external behavior the test needs.
- Test mapping and validation at their owning function with real inputs. Test
  protocol, context, ordering, and lifecycle with the real interacting
  components and a focused external peer where needed.
- Never reimplement the subject's own logic, such as its scheduling, retry, or
  cleanup, in a fake. Do not replace a running subject's methods to coordinate
  a test; use explicit gates or an observation seam.
- Keep each helper module focused on one concern, and share only the mechanics
  several tests need. Do not build an omnibus scenario simulator.
- A fake rejects commands it does not support: no catch-all empty response,
  success, or silent no-op for an unsupported operation.
- Base a fake's ordinary responses, including their ordering, on the real
  dependency's source or contract. Name inconsistent, missing, and stale
  responses as fault injection: they establish how the code under test reacts,
  not how the dependency behaves.
- Assert observable decisions, delivery, state, and cleanup. Do not reassert
  fake setup flags or claim that a recorded call proves the resulting behavior.

**Review gate:** inspect changed helpers and peers with their consuming tests.
Remove duplicated setup and unnecessary simulation before extracting modules.
Reject any abstraction that hides the scenario, copies the subject, or requires
more machinery without removing repeated mechanics. Preserve meaningful
scenarios and verify that plausible regressions fail. Passing counts and
smaller individual files do not establish a better test design.

## Isolation

These rules apply to tests in the default unit run, not to live end-to-end
tests. Every such test must pass alone, in any order, and beside any other test
running in parallel.

- Write files under a per-test temporary directory, never into the repository
  or a fixed temporary path.
- Bind servers to a free port obtained through one shared helper, not a fixed
  port.
- No module-level mutable state shared between tests; build it in a fixture.
- No live network. Use doubles at the transport or local peers only.
- Await or cancel every task, process, and server the test starts, including
  on failure, before the test ends.

## Time is a hung-test guard, not proof

Prefer time-agnostic tests. Prove ordering, concurrency, cancellation, and
lifecycle behavior with events, gates, barriers, observable state transitions,
and awaited completion. Hold an operation at the boundary, assert while it is
blocked, release it, and await confirmed completion.

Run a test under a controlled clock when the code under test owns timers, such
as intervals, retries, and heartbeats, so those timers and the suite's waits
never cost wall time. That is the environment, not the proof.

**Deliberately advancing the clock belongs only in tests whose claim is
specifically "this deadline expires."** Do not advance time only to make work
run, establish ordering, or prove cleanup. In a deadline-expiry test, establish
the relevant wait before advancing the clock. Never use a sleep, elapsed wall
time, a grace-period delay, or "it finished within a duration" as proof. A fake
that must hang until cancelled waits on an event that is never set, not on a
long sleep.

- A timeout around a test is a hung-test guard. It must not be the mechanism
  that establishes the outcome.
- To prove a timeout's fail-closed path, use a public timeout of `0` when its
  contract supports "check now". When the claim requires deadline expiry, use
  the controlled clock. Do not loosen the product's validation to allow `0`,
  and do not wait out the real grace period.
- A timeout of `0` proves "still pending at the wait". It does not prove the
  complementary branch, work that finishes before the wait succeeds. Cover that
  with a sequence that completes, not with a longer sleep.

Real subprocess and network readiness stay independent of a controlled clock.
Cleanup must account for resources created during failed or cancelled startup
and await their confirmed release. Before advancing virtual time, await
unrelated responses already in flight.

## Tests run on every supported operating system

Test across the operating systems the project supports; do not skip one. Build
host paths with temporary directories and path utilities, never a hard-coded
`"/opt/..."`, which is relative on Windows because it has no drive.

Where behavior differs by operating system, write one table that runs
everywhere, each row naming the systems that accept it. A skip is only for a
boundary that cannot run on that system, with a stated reason, never for a
path, a separator, or an assertion that is awkward there. A skip is a missing
branch on the skipped system. Check the actual CI matrix before claiming
cross-platform validation.

## Pick the check that proves the changed boundary

Source-level tests do not prove that an installed package imports, that a
packed artifact works for its consumers, or that a native library links. When a
change touches packaging, public exports, generated code, or a build output,
run the check that exercises that real boundary. Read the project's task runner
for the exact command and prerequisites rather than copying a raw invocation.
Never publish as a validation probe.

## Documentation snippets

Runnable code blocks in a README or other documentation are executed by the
test suite against the real built artifact, not copied into a separate test
file as an approximation. Testing every snippet is the default. Opt a block out
only when it cannot run as real code (pseudocode, a deliberately incomplete
fragment), and mark it explicitly, never by omission. A change that adds a
runnable snippet and skips it has a bug.

## Bugs and skips

- A skipped, disabled, or silently ignored failing test is always a blocking
  issue.
- A fix for a confirmed bug comes with a test that fails before the fix and
  passes after it.
- Never weaken an assertion, add a blanket retry, or disable a failing test to
  get a green run. Report uncertainty, material gaps, and blocked checks
  explicitly.
