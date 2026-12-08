# Rust flavor

Read with the shared rules in [SKILL.md](../SKILL.md).

## Layout

Tests live in each crate's `tests/` directory and exercise public APIs; no
inline `#[cfg(test)] mod tests` in `src/`. Put shared plumbing in
`tests/common/mod.rs` with a documented `#![allow(dead_code)]` allowance. Keep
test bodies readable as behavior; raw boundary plumbing stays inline only when
it is the subject.

In a mixed-language repository, keep each language's own test idiom. Do not
import one language's layout rules into another's tests.

## Deterministic scenarios

For synchronous code, supply elapsed time, timestamps, random samples, and
event sequences as explicit inputs rather than real sleeps, elapsed-time
assertions, or an async runtime.

Use `proptest` when generated sequences add meaningful coverage beyond readable
focused regressions. Do not require a state-machine framework for every type.

For tooling that starts a real process or uses I/O, use observable readiness,
owned temporary paths, and confirmed cleanup. Isolate build and install
outputs.

## Real boundaries

If the crate exposes foreign-language bindings or a native library, test
through the real ones where they are the subject. Do not mock away marshalling,
dispatch, loading, or packaged imports. A test of the library's own logic does
not prove that a binding converts values correctly.

## Documentation snippets

Include a crate's README in its crate documentation so `cargo test --doc` runs
every fenced Rust block. Opt a block out only with rustdoc's own markers,
`` ```rust,ignore `` or `` ```rust,no_run ``.

To keep setup out of a rendered example, prefix the line with `# `: rustdoc
hides it while still compiling and running it. Use that only in rustdoc
comments. A README is also read on its repository and registry pages, which
show those lines literally, so keep setup visible there.
