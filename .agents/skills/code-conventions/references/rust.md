# Rust flavor

Read with the [core conventions](core-conventions.md).

## Design and ownership

- Prefer guard clauses, `match`, `?`, iterators, and expressions when they
  clarify intent.
- Use intent-named helpers rather than repeated marshalling, filtering, or raw
  map manipulation.
- No crate-level or process-wide mutable state or singletons. Pass owned state
  explicitly, keep `mut` tightly scoped, and take `&T` unless mutation is
  needed.
- Reconsider the ownership design before adding `Cell`, `RefCell`, `Mutex`, or
  defensive clones. Resolve borrow and lifetime problems at their cause; do not
  add diagnostic suppressions to hide them.
- Give types the standard derives their actual use warrants. Strong types own
  domain constraints.
- A validator that must report every problem, rather than stop at the first,
  may deliberately walk an untyped value by hand. Do not replace that boundary
  with typed decoding, which stops at the first error.
- For mutable aggregates, validate before mutating so a rejected call leaves no
  partial update, and preserve documented ordering.
- Library code avoids panics and lossy numeric coercion.

## Public API

Use the [Rust API Guidelines checklist](https://rust-lang.github.io/api-guidelines/checklist.html)
when introducing or changing public items. Apply it to the type's actual role;
do not add traits, builders, or abstractions solely to tick a box.

- **Validate in the library ([C-VALIDATE](https://rust-lang.github.io/api-guidelines/dependability.html#c-validate)).**
  Semantic constraints must hold for direct Rust callers. Use private-field
  newtypes and fallible constructors for constrained values. Deserialization
  must preserve the same validation.
- **Use standard traits ([C-CONV-TRAITS](https://rust-lang.github.io/api-guidelines/interoperability.html#c-conv-traits)).**
  Prefer `From`/`TryFrom` and `FromStr` for conversions; use `Display` and
  `Hash` where meaningful. Parsing and formatting of one vocabulary share one
  canonical table. Error types implement `std::error::Error` and remain
  `Send + Sync`.
- **Document public contracts ([C-FAILURE](https://rust-lang.github.io/api-guidelines/documentation.html#c-failure)).**
  Put input constraints, failure behavior, and lifecycle obligations on the
  public item, not only in a private module. Public items carry rustdoc,
  including their error and panic contracts.
- **Make examples usable ([C-QUESTION-MARK](https://rust-lang.github.io/api-guidelines/documentation.html#c-question-mark)).**
  Propagate success-path errors with `?`; explicit rejection assertions may use
  `expect_err`. Keep examples executable under the project's doc-test runners.

## Compatibility

- Declare the minimum supported Rust compiler in the manifest and run the
  tests on that version. Raising it is a breaking change.
- Check a public API change against its base with `cargo-semver-checks`.
- The compatibility checker does not detect every type, lifetime, or behavior
  change. Review those against the supported API contract as well.
- Generated code that is part of the public contract is regenerated with the
  project's recipe, never edited by hand, and reviewed with its source.
