# TypeScript flavor

Read with the [core conventions](core-conventions.md).

## Types and API design

- Types are part of the API. Preserve inference, named public options
  interfaces (`<Thing>Options`), and compatibility for callers.
- Express a single source of truth with named constants, discriminated unions,
  schemas, or small intent-named helpers. Do not repeat protocol strings.
- Validate untrusted input with the existing schema and its inferred types
  where available.
- No explicit `any` in library source. Narrow unknown external values instead
  of asserting away a boundary. Prefer named exports and domain-specific types.
- Keep an established construction pattern for existing classes. Prefer
  factories for new top-level entry points that apply defaults or inject
  dependencies.

## Compiler and package boundaries

- Read the affected package's `tsconfig.json`, ESLint config, and manifest
  before editing; they own the module settings. Use strict TypeScript.
- Follow the surrounding import-path style rather than adding `.js` extensions
  everywhere. Use `import type` for type-only imports.
- Optional peer dependencies stay optional: preserve lazy loading and import
  isolation, and keep peers external in the bundler configuration.
- Public changes must work through the declared ESM, CJS, and declaration
  exports. `package.json#exports` and the bundler entries own the output
  mappings.
- Follow each manifest's Node engine and the workspace's pinned toolchain.
  Packages in one workspace need not declare the same minimum. Do not change
  engines as incidental cleanup.

## Async

Prefer async/await for sequential work and explicit error ownership. Preserve
promise identity when sharing an in-flight operation; an `async` wrapper must
not change that contract. Never leave a rejected promise or a cancelled
operation unobserved.

## Logging and errors

Log through the project's logger interface, with concise messages and
structured context rather than printf-style placeholders. When calling a
caller-supplied logger, wrap it so a logging failure cannot replace the
original error.

Use the existing typed error classes so callers can distinguish failures
without parsing text.
