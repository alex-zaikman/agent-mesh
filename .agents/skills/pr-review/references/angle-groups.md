# The six angle-groups

A worker reads this intro and only its own group's section, plus any guideline
skill that section names, which owns that rule. For a guideline skill with
language flavors, read the flavor for the language under review as well.

Every finding has exactly one owning group. Test code belongs to Test Quality
alone, which applies every angle to it; other groups review non-test code. A
worker applies only its own angles and drops anything belonging to another.
Different groups may return distinct findings on the same line when reasons
and consequences differ.

**A — Style & Hygiene**
- DRY, single source of truth, no magic numbers or strings
  (`code-conventions`): a repeated comparison or shape counts too; if no
  constant or helper exists, the fix creates one. Similar-looking syntax alone
  is not duplication: generated code and intentional shape declarations are not
  findings.
- Comments (`code-conventions`, "Comments").
- Files that mix unrelated concerns (`code-conventions`).

**B — Design & Reuse**
- Challenge the goal and owning-layer assessment from
  [pr-target-scope.md](pr-target-scope.md). Ground objections in the real
  use case, existing owners and consumers, and concrete contract differences.
  Distinguish a supported redesign concern from a preference or an unproven
  reuse hypothesis; do not assume the issue's proposed approach is correct.
- Idiomatic constructs (`code-conventions`); weigh real tradeoffs (recursion on
  deep input is a regression).
- Reuse of an existing helper over new logic (`code-conventions`). No claiming
  duplication or its absence without searching the codebase.
- Ground any library or API behavior in current docs or source; a plausible
  name or signature is not evidence. Prefer an established third-party tool
  over hand-rolling when it fits the project's dependency constraints.

**C — Runtime Safety & Observability**
- Concurrency and memory safety: unsynchronized shared state, check-then-act
  races, unsafe memory access. Flag the pattern with the concrete
  interleaving that triggers it. A claimed wrong outcome of a multi-step flow
  belongs to Edge-Case Flow Analysis, where it gets proven.
- Boundary safety: panics or crashes on malformed input, lossy numeric
  coercion, partial state updates, and unclear ownership of handles or buffers.
- Logging (`code-conventions`): flag failure paths or non-obvious branches with
  none, and logs that are noisy or carry personal data (identifiers, contents,
  secrets). Do not demand logs or async gates in pure, synchronous computation.

**D — Test Quality**
Test code belongs here alone. Read the whole `test-conventions` skill and its
flavor for the language under review, and apply A–C more strictly than on
production code. Every unmet item of the skill's "Before finishing" checklist
is an `issue:`, not a nit. Assess the changed behavior and the relevant
existing tests even when no test file changed. Look for:

- Missing complementary branches. Map each changed dispatch, condition,
  timeout, or operating-system decision to the test that proves each reachable
  outcome, and name the regression each proposed test would catch. Passing
  tests or high line coverage alone are not evidence.
- Assertions of plumbing or assumptions instead of a named projection of the
  decision.
- A test that branches on scenario or kind, or retypes a literal the fake or
  the product already names.
- The interaction under test patched away, or a mock of the unit under test.
- A wall-clock sleep or a waited-out grace period used as proof.
- A skipped, disabled, or silently ignored failing test. Distinguish an
  explicitly unavailable boundary from hiding a regression.
- A helper or model module that looks like a collected test, or the reverse.
- Generated output reviewed without its source: an updated checksum or a
  passing source-level test does not prove a shipped artifact.

**E — Edge-Case Flow Analysis**
Owns failures that need a *sequence* of state transitions or interactions. A
strange input alone isn't one, and a defect in a single local decision belongs
to Logical Bugs. The **mapper** writes state down before hunting, limited to
components the diff touches:
1. **Invariants** — promises the changed flows must keep, from the issue,
   plan, PR description, tests, and docstrings. Never invent behavior.
2. **State table** — states × events (repeat, retry, cancel, disconnect,
   another actor's in-progress change); mark each cell handled, rejected, or
   impossible. Unmarked cells are candidates.
3. **Side-effect gaps** — list each flow's side effects in order (validation,
   mutation, external calls, returned decisions); at each gap ask what happens
   on failure, double run, retry after timeout, stale or repeated input, or
   interrupt and resume. Do not invent async interleavings inside a synchronous
   call.

The mapper returns hypotheses (start state, triggering sequence, the real
source that can produce it, the invariant broken) and a one-line-per-flow
**coverage map** (`clean`, `hypothesis`, or `not examined`). It ranks the
hypotheses by how likely a real use is to hit them and by consequence, and
leaves out rare cases with a small consequence. The shared skeptic proves or
drops each hypothesis. Where the component has a simple
model of expected behavior, a model-based or property-based test is the
preferred proof when the project already uses such a library (the
`test-conventions` flavor names it): it also finds missed sequences and shrinks
failures. Otherwise exercise deterministic event sequences against that model
with the existing test helpers. Preserve the triggering sequence as a readable
regression; do not introduce a new testing library just for review.
Surviving findings carry their flow in `fix_note`.

**F — Logical Bugs**
- The **explorer** maps changed local decision points (calculations,
  conditionals, boundaries, callers, existing tests) and returns only
  concrete hypotheses with the input/state and path that should expose each,
  ranked and trimmed the way the mapper's are.
- One **skeptic** takes hypotheses from both the explorer and the Edge-Case
  mapper, loading PR-head context once. For each it independently
  reconstructs the path from source and proves the failure with a repro
  script or a test that fails on current code. Reasoning alone isn't enough;
  if it can't be cheaply proven, drop it. Every drop comes back with its
  reason and footprint for a no-fix record ([no-fix-records.md](no-fix-records.md)).
- **No rabbit holes.** Before investing in a hypothesis, the skeptic weighs
  how likely a real use is to hit it and how bad the consequence is. A rare
  edge case with a small consequence is not pursued: no repro and no deep
  read. Attention, time, and budget go to failures a real use can hit and to
  severe ones (data loss, corruption, security exposure, a crash on a main
  path). A hypothesis not pursued comes back as `not_pursued` with a one-line
  reason. It is neither a finding nor a no-fix record.
- It also proves **reachability**: the repro drives real public entry points,
  or the proof cites the production caller chain or event source that
  produces the start state and sequence. Failures that need poking private
  state, mocking away a guard, or events no real source emits are dropped.
- A proven, reachable defect outside the scope ([pr-target-scope.md](pr-target-scope.md)) is
  not dropped: it comes back marked `out_of_scope`, with why. Only claims
  that aren't real are dropped.
- Skeptic-confirmed findings (E and F) ship with their proof and are always
  `issue:` — only confirmed defects, never nits or suggestions.

Security review is a separate task: run a dedicated security review when one
is requested. Do not imply these six angles establish security coverage.
