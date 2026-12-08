# agent-mesh

A lightweight layer for spawning agents and enforcing how they communicate:
explicit `can_talk_to` / `listen_to` boundaries over NATS and JetStream, with
a trusted sidecar per agent. See [README.md](README.md) for the design summary.

Status: early design. There is no code yet. When `docs/architecture.md` exists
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

Boundary enforcement needs negative tests: a send outside `can_talk_to` and a
subscription outside `listen_to` must fail, at the sidecar and, for untrusted
agents, at the broker.

## Documentation

Tracked Markdown is limited to `README.md`, `AGENTS.md`, `CONTRIBUTING.md`,
`SECURITY.md`, and skill files. Do not add other tracked `.md` files unless
the developer asks.

`docs/` is git-ignored and local to this machine. Design notes, drafts, and
local plans go there. Never commit it or move its content into tracked files
without being asked.

## Commands

None yet. Add the install, lint, type-check, and test commands here with the
first code.

## Git Workflow

- For now, commit and push directly to `main`; no branches or pull requests.
- Commit as the developer's personal identity. The repository's git config
  provides it; do not override it.
- Use conventional commits: `feat:`, `fix:`, `refactor:`, `test:`, `docs:`,
  `chore:`.
- Never commit secrets, credentials, or `.env` files.
