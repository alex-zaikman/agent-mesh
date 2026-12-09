# agent-mesh

A lightweight layer for spawning agents and enforcing how they communicate:
explicit `can_talk_to` / `listen_to` boundaries over NATS and JetStream, with
a trusted sidecar per agent. See [README.md](README.md) for the design summary.

Status: early development. The packages are built one at a time, and agents
cannot be spawned yet. When `docs/architecture.md` exists
in your checkout, read it before design or implementation work; it is the
full design. It is local only (see [Documentation](#documentation)), so a
fresh or cloud clone will not have it.

## Engineering Standard

Understand the problem before changing code. For defects, establish the root
cause with evidence and fix it at the layer that owns the behavior. For other
changes, establish the intended outcome and constraints.

Before implementation, form a plan proportional to the work: scope, approach,
owning layer, important scenarios, and validation. Prefer the smallest clear
solution that reuses existing patterns. Do not add abstraction for possible
future reuse.

Keep one source of truth for each rule, value, and helper, and reuse it;
never write a second copy. Subjects and the protocol live in `contract`,
commands in the `justfile`, layer rules and tool settings in
`pyproject.toml`, and test plumbing in `tests/toolkit/`.

Assess whether tests meaningfully cover the affected behavior. Validate
realistic flows, including concurrency and failure paths. Passing tests or
high coverage alone do not establish correctness.

Report what was verified, what remains uncertain, and any checks not run.

## Design Invariants

These are the properties the project exists to provide. A change that weakens
one is a design change: raise it with the developer first.

- **Boundaries are enforced, not advisory.** The sidecar checks every send
  against `can_talk_to`. For untrusted agents, broker-level NATS permissions
  mirror the contract so a compromised agent cannot bypass it.
- **Credentials stay on the trusted side.** NATS credentials and master
  secrets never enter an agent's sandbox. Agents get only short-lived, scoped
  task credentials from the sidecar. Base images stay stateless.
- **Agent-agnostic.** The layer prescribes no prompts, roles, or business
  logic. Keep framework- or vendor-specific behavior out of the core.
- **Local-first, outbound-only.** Everything runs offline on localhost, and
  remote topologies use outbound connections only: no inbound ports.

## Code Structure

One package per concern, under `src/agentmesh/`. Each package's docstring
states what it owns.

```
src/agentmesh/
├── spawner/      # public entry point; wires the other packages together
├── sidecar/      # trusted per-agent daemon: enforcement, delivery, wake-up
├── steering/     # bridges for people to observe and steer (e.g. Slack)
├── bus/          # NATS and JetStream client access; the only user of `nats`
├── broker/       # NATS server administration and per-agent permissions
├── credentials/  # short-lived task credentials; master secrets stay here
├── runtimes/     # ways to run an agent: in-process, subprocess, MicroVM
├── bridge/       # agent side of the sidecar link; runs inside the sandbox
└── contract/     # shared definitions: pure data and rules, no I/O
```

A package imports only from packages listed below it, and never from a
package on its own level. The rules live in `[tool.importlinter]` in
`pyproject.toml`, their single source of truth; `just imports` enforces them
and fails when a new package is not placed in a layer. Changing a rule is a
design change: `bridge` in particular runs untrusted inside the agent sandbox
and must never be able to import code that holds credentials or reaches the
bus.

Put new code in the package that owns the concept. Add a package only for a
new concern, and place it in a layer in the same change.

Tests go in `tests/<package>/`, mirroring the source tree.

## External Behavior

NATS, JetStream, `nats-py`, MCP, and MicroVM runtimes all change between
versions. Before relying on a behavior (subject wildcard matching, permission
semantics, consumer ack and redelivery rules, auth mechanisms), verify it in
current primary documentation and in the released version you install, then
exercise it against a real `nats-server`. NATS wildcards match whole
dot-separated tokens, not substrings; keep subject naming and allowlist
patterns consistent with that.

## Skills

Shared skills from [alex-zaikman/skills](https://github.com/alex-zaikman/skills)
are installed in `.agents/skills/` (Codex) and linked from `.claude/skills/`
(Claude Code), pinned in `skills-lock.json`. Before starting work, identify,
read, and apply the skills relevant to the task, and reassess when the work
moves from investigation to implementation, testing, or review. Read a
`SKILL.md` directly when automatic loading is unavailable.

| Skill | Use when |
|---|---|
| [code-conventions](.agents/skills/code-conventions/SKILL.md) | writing, editing, or reviewing source code |
| [test-conventions](.agents/skills/test-conventions/SKILL.md) | writing, extending, or reviewing tests, or assessing coverage |
| [plan-issue](.agents/skills/plan-issue/SKILL.md) | turning an issue or described task into an implementation plan |
| [pr-review](.agents/skills/pr-review/SKILL.md) | reviewing a pull request, only when explicitly asked |
| [address-review](.agents/skills/address-review/SKILL.md) | handling review feedback or pasted findings |
| [code-cleanup](.agents/skills/code-cleanup/SKILL.md) | a cleanup or simplify pass without behavior change |
| [stacked-prs](.agents/skills/stacked-prs/SKILL.md) | splitting work into stacked pull requests |

Do not edit files under `.agents/skills/`: `npx skills update` overwrites
them. Improve a skill in its source repository, then update it here and
commit the diff. Propose a focused update to this file when work reveals an
outdated rule or a recurring gap.

## Testing

There are two kinds of test. Unit tests cover one package and live in
`tests/<package>/`. End-to-end tests run a whole scenario across packages
against a real `nats-server` and live in `tests/e2e/`, created by the first
such test. Repository-anchored paths are defined once in `tests/paths.py`,
created by the first test that needs one.

Toolkit first: `tests/toolkit/` holds all reusable test plumbing, such as
fixtures, local peers, captures, and assertions. A test contains its scenario
and nothing else. When a test needs plumbing that does not exist, search the
toolkit, add the plumbing there, then write the test with it.

Tests run in parallel and in random order, and each must pass alone.

Test against real local peers, not mocks of the bus. Start a real
`nats-server` (with JetStream where needed) as a test fixture with confirmed
startup and cleanup. Keep doubles at boundaries that genuinely cannot run
locally, such as a remote LLM or a hypervisor.

Prove ordering, concurrency, delivery, and lifecycle behavior through explicit
synchronization: events, gates, barriers, or observable state. Never use
fixed sleeps or elapsed wall time as proof. Hold an operation at the relevant
boundary, assert while it is blocked, then release it and await confirmed
completion. Test timeouts, heartbeats, and redelivery with a controlled
clock or broker-side settings, not by waiting.

Boundary enforcement needs negative tests. A send outside `can_talk_to` must
fail, at the sidecar and, for untrusted agents, at the broker. The sidecar
subscribes only to the contract's subjects, and for untrusted agents the
broker must refuse any other subscription.

## Documentation

Tracked Markdown is limited to `README.md`, `AGENTS.md`, `CONTRIBUTING.md`,
`SECURITY.md`, and skill files. Do not add other tracked `.md` files unless
the developer asks.

`docs/` is git-ignored and local to this machine. Design notes, drafts, and
local plans go there. Never commit it or move its content into tracked files
without being asked.

## Commands

The `justfile` is the single source of truth for commands, and
`pyproject.toml` for tool configuration. Run `just` to list the recipes. Do
not copy commands into documentation or call the underlying tools from
hooks or CI: call the recipe.

- `just install` installs the project, dev tools, and git hooks.
- `just test` runs the tests.
- `just check` runs every check, the tests included. Run it before each
  commit.

Dependencies are managed with `uv`.

## Git Workflow

- Never commit to `main` directly. Work on a branch, push it, and open a pull
  request for the developer to review. Pull requests follow
  [CONTRIBUTING.md](CONTRIBUTING.md#commits-and-pull-requests). Never merge one
  yourself.
- Commit as the developer's personal identity. The repository's git config
  provides it; do not override it.
- Use conventional commits: `feat:`, `fix:`, `refactor:`, `test:`, `docs:`,
  `chore:`. A commit hook rejects other messages.
- Do not skip the git hooks. They scan for secrets and run `just check`.
- Never commit secrets, credentials, or `.env` files.
