# TypeScript flavor (Vitest)

Read with the shared rules in [SKILL.md](../SKILL.md).

## Layout and reusable boundaries

Read the affected package's Vitest config first, and its test README if it
has one. Tests use Vitest `describe`/`it` in mostly flat `*.test.ts` files;
there is no one-class-per-file rule. Keep tests grouped by behavior, and keep helpers
separate when sharing them makes the scenario clearer.

Reuse the package's shared test utilities and nearby support modules. If the
project has a harness that drives the real runtime with only the network
replaced, use it for realistic multi-component flows. A fake at one seam is
useful, but is not proof of transport behavior.

Keep live scenarios behind their own Vitest config, so the default run excludes
them.

## Ordering, time, and cleanup

Use explicit deferred promises, gates, barriers, or observed state transitions.
Fixed sleeps and elapsed wall time are not evidence.

Use fake timers for expiry and deadline behavior. Vitest's `vi.waitFor`
advances fake timers automatically when they are enabled, so use explicit event
gates when testing ordering rather than letting polling drive the scenario.

Own every resource. Reuse `await using` / `AsyncDisposable` fixtures where
available; otherwise await cleanup in `finally`. Cover failed and cancelled
startup, restore mocks and timers, and confirm owned processes and listeners
exit.

For state machines, table-driven event sequences or a small model can expose
repeated, cancelled, and restarted flows without introducing a new test
framework.

## Consumer checks

Public or package changes need consumer proofs against the built package: root
and subpath imports, optional-peer isolation, ESM and CJS, and type
declarations. Build the package before running those proofs directly.

Use host-native temporary paths and path utilities; do not skip an operating
system to hide separator assumptions.
