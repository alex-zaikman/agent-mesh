# Core code conventions

The rules that hold in every language. `code-conventions` adds a flavor per
language on top of them, and `code-cleanup` applies them to code that is
already written.

These are defaults. The repository's own instructions, tool configuration, and
established style take precedence wherever they differ.

When two rules pull against each other, decide in this order: correct
behavior, code that states its intent, one definition per concept, the fewest
parts.

## Simplicity

- Prefer the smallest solution that does the job. Build for what is needed
  now: no parameter, option, hook, or layer for a caller that does not exist.
- Give each function one concern, with direct, declarative control flow. Prefer
  guard clauses, early returns, and the language's dispatch construct over
  nested branches and long conditional chains on one value.
- Use an idiomatic construct or a new abstraction only when it demonstrably
  reduces complexity. A wrapper that only forwards and an abstraction with one
  use and no boundary to enforce do not.
- Plain beats short. Do not compress code into nested conditional expressions
  or dense one-liners to save lines.
- Do the work once: no repeated lookup, computation, parse, or copy of the same
  data, and no call per item where one call covers the batch. Add a cache or
  an optimization only for a measured need.

## Intent

- Write intent-oriented code: the reader should see *what* is meant, not decode
  *how* it is done. Name for intent, and hide bookkeeping behind a small helper
  or property with an intent-revealing name.
- Branch on *what to do*, not *which function to call*, and compute the varying
  part once instead of duplicating a call across both branches of a
  conditional.

## One definition per concept

- Keep a single source of truth for a value, rule, or closed vocabulary used in
  more than one place: one definition (a constant, an enumeration, a schema, or
  a small helper) that every site references. A literal retyped in a producer
  and in the consumer that reads it fails silently on a typo. This includes
  tests: a status, label, or error message typed in a fake and again in an
  assertion is two copies. A new member of a vocabulary that already has a
  definition is added there, not typed where it is used.
- Before writing new logic, search the codebase for an existing helper that
  does or almost does it. Search by what the code does, not only by the name
  you would give it. Extending it beats a parallel implementation.
- Share code for shared meaning, not shared shape. Keep distinct vocabularies
  separate: do not merge two sets that only happen to share some values today,
  or two blocks that look alike but change for different reasons.
- An abstraction that needs a flag or a branch per caller is the wrong one.
  Inline it and let the real shape show.

## Ownership and boundaries

- Keep logic in the module that owns the concept. High-level code does not
  reach into low-level details, and a transport layer holds no policy.
- Split files that mix unrelated concerns, and keep together what changes
  together. Judge by cohesion, not line count: more files do not make code
  modular while the responsibilities stay tangled.
- Pass state explicitly. No process-wide mutable state or singletons, and no
  state smuggled out through closures. If a design forces either, restructure
  ownership instead.
- Know which resources a component owns and which it borrows. Release owned
  ones on every path, including a failed or cancelled startup.
- Validate untrusted input once, at the boundary that owns it, with the
  existing schema or constructor. Do not recreate its rules elsewhere. Inside
  the boundary, do not re-check a state the types and callers already rule
  out, or add a fallback for it.
- Put shared authentication, retry, and error handling at the common request
  boundary. Defaults must be predictable; a new retry needs a failure model
  that supports it.
- Fix the root cause, never bolt on a patch: no special case, flag, wrapper,
  or catch added at the call site, and no suppressed diagnostic to hide the
  problem. Prefer the fix that deletes or simplifies. If the same area needs a
  second or third fix, stop and rethink the design.

## Logging and errors

- Log through the project's logger, never with print or console output in
  library code.
- Log failure paths and non-obvious branches. Keep logs quiet and free of
  personal data, credentials, secrets, and sensitive user content.
- Report failures with typed errors that callers can tell apart without
  parsing text. Reuse the project's existing error types and formatters
  instead of hand-rolling a message.
- Catch only at a real recovery, translation, or cleanup boundary. Preserve
  the cause, and never turn a failure into silent success.
- Missing required configuration is an error raised to the caller, not a log
  line followed by a process exit.

## Comments

Comments state facts about the code as it is now, not how it got there: never
"extracted from X", "ported from Y", "changed from Z", and no session, pull
request, ticket, or line-number history. Version control already owns that
history.

A comment earns its place only by saying something a reader cannot get from
the code itself: a non-obvious invariant, a race or ordering guarantee, a
workaround for a specific external bug, a scope boundary that looks like it
should be wider than it is. Never restate what the code already says.

If a function needs a long comment to be understood, the function is doing too
much. Split it into named functions whose names carry the "what", and keep the
comment for the one "why" that cannot be named away. Prefer removing that class
of comment over compressing it.

Never put issue-tracker references in code: no issue IDs, tracker URLs, or
ticket numbers in comments, docstrings, or strings. Explain the *why* in plain
terms instead. Branch names, commit messages, and pull request descriptions may
reference issues.

## Before finishing

Reread the diff for:

- Leftovers: debug output and temporary logging, commented-out code, code the
  change made unreachable, and any import, variable, parameter, function, or
  file that nothing uses. Delete them; version control keeps what was there.
- A concept defined twice.
- An assertion or cast that conceals a broken contract.

A passing linter does not establish design quality.
