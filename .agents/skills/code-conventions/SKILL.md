---
name: code-conventions
description: Coding conventions for source code, with language flavors for Python, TypeScript, and Rust. Covers simplicity, single source of truth, single-concern functions, intent-revealing code, ownership of state and resources, input validation, logging, error handling, and comment style. Read before writing or editing source code in any language, and when reviewing a diff for design quality. Tests also follow test-conventions.
---

# Code conventions

Before writing or editing code, read both parts:

1. The [core conventions](references/core-conventions.md), which hold in every
   language.
2. The flavor for the language being edited:

   | Language | Flavor |
   |---|---|
   | Python | [references/python.md](references/python.md) |
   | TypeScript | [references/typescript.md](references/typescript.md) |
   | Rust | [references/rust.md](references/rust.md) |

   For any other language, apply the core conventions in that language's own
   idiom.

Both are defaults. The repository's own instructions, tool configuration, and
established style take precedence wherever they differ.

Test code also follows the `test-conventions` skill.
