# Vetting a third-party library

Used by Phase 4 for each serious candidate. Every item cites its evidence: the
release page, the issue tracker, package metadata, or the tagged source file.

- **Maintenance:** recent releases, issue and pull request responsiveness,
  maintainer continuity, and real adoption.
- **Fit:** license, dependency weight, and the constraints of the calling
  code, by ecosystem below.
- **Compatibility:** the candidate's own pins against the project's lockfile
  and against every dependency group or optional extra it would join.
- **The capability itself:** read it in the tagged source of the release you
  would pin, not in docs for the main branch. Where permitted, probe uncertain
  behavior with the installed version in an isolated environment. If it cannot
  be confirmed, report it as unconfirmed with the call that would confirm it;
  the plan's Approach records it.

Do not add a library for a mechanism a small existing helper already owns.

## By ecosystem

- **Python:** supported Python versions, typing, async support where the
  calling code is async, and conflicts between optional extras.
- **TypeScript and Node:** the package's Node engine, ESM and CJS consumers,
  type declarations, cancellation support, bundler externals, and optional
  peer dependencies. Never bundle an optional peer or require it on unrelated
  imports.
- **Rust:** the declared minimum compiler version, the workspace lockfile,
  target support such as Wasm, foreign-language bindings, and the split
  between build tooling and runtime dependencies.
