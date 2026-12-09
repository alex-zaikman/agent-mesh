# Contributing to agent-mesh

Thank you for your interest in agent-mesh. This guide covers how to propose
changes and what a change needs before it lands.

> [!NOTE]
> The project is in early development: the packages are built one at a
> time, and agents cannot be spawned yet.

## Before You Start

Open an issue before writing code for anything beyond a small fix. The design
is still settling, and an issue lets us agree on the approach first.

Read [README.md](README.md) for the design and [AGENTS.md](AGENTS.md) for the
engineering rules. AGENTS.md is written for coding agents, but it is the
authoritative rule book for human contributors too.

## Development Setup

### Prerequisites

- Git
- [uv](https://docs.astral.sh/uv/), which manages Python and dependencies
- [just](https://just.systems), the command runner
- [`nats-server`](https://docs.nats.io/running-a-nats-service/introduction/installation),
  which tests run against as a real local peer

### Getting Started

```bash
just install   # the project, dev tools, and git hooks
just check     # every check; run it before each commit
```

The `justfile` is the single source of truth for commands. Run `just` to list
them.

### Code Layout

The code lives in `src/agentmesh/`, one package per concern. AGENTS.md
describes each package and the dependency rules between them, which
`just check` enforces.

### Agent Skills

The repository ships coding-agent skills, pinned in `skills-lock.json`. They
also hold the code and test conventions this project follows. A fresh clone
already contains them; to restore or update them:

```bash
npx skills install   # restore what skills-lock.json lists
npx skills update    # update, then review and commit the diff
```

Do not edit files under `.agents/skills/` here. Propose skill changes in
[alex-zaikman/skills](https://github.com/alex-zaikman/skills).

## Design Invariants

A change must keep these properties. If it cannot, raise it in an issue first.

- `can_talk_to` and `listen_to` are enforced at the sidecar and, for untrusted
  agents, at the broker.
- NATS credentials and master secrets never enter an agent's sandbox.
- The core stays agent-agnostic: no prompts, roles, or framework-specific
  logic.
- Everything runs offline on localhost; remote links are outbound only.

## Code and Tests

Code follows the
[code conventions](.agents/skills/code-conventions/SKILL.md) and tests follow
the [test conventions](.agents/skills/test-conventions/SKILL.md). The rules
that matter most here:

- **Keep it simple.** The smallest clear solution, one concern per function,
  one source of truth for each value or rule.
- **Two kinds of test.** Unit tests for one package in `tests/<package>/`;
  end-to-end tests across packages in `tests/e2e/`.
- **Toolkit first.** Reusable test plumbing lives in `tests/toolkit/`. A test
  holds only its scenario; add missing plumbing to the toolkit first.
- **Parallel and random order.** Every test passes alone, in any order, and
  beside others; `just test` runs them that way.
- **Test against a real `nats-server`**, not a mock of the bus. Keep doubles
  for boundaries that cannot run locally.
- **No sleeps as proof.** Prove ordering, delivery, and lifecycle with
  explicit synchronization: events, gates, or observable state.
- **Test the boundaries.** A send outside `can_talk_to` must be shown to
  fail. The sidecar subscribes only to the contract's subjects, and for
  untrusted agents the broker must be shown to refuse any other
  subscription.
- **Verify external behavior.** Check NATS, JetStream, and library behavior in
  current documentation and the released version, not from memory.

## Commits and Pull Requests

Use [Conventional Commits](https://www.conventionalcommits.org/) for commit
messages and pull request titles:

```
type(scope): description
```

**Types:** `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`,
`chore`

**Scopes:** the package names: `spawner`, `sidecar`, `steering`, `bus`,
`broker`, `credentials`, `runtimes`, `bridge`, `contract`

A git hook checks each commit message.

**Examples:**

- `feat(sidecar): enforce can_talk_to on send`
- `fix(bus): redeliver unacked work-queue messages`
- `test(spawner): cover a listen_to subject outside the contract`

A pull request should:

1. Reference the issue it addresses.
2. Stay focused on one change.
3. Include tests for new or changed behavior.
4. Explain why the change is needed, what it does, and its boundaries.
5. Pass a cleanup and a review-and-fix pass before it is merged, as
   [AGENTS.md](AGENTS.md#git-workflow) describes.

## Issues

Prefix issue titles with the component they concern:

| Prefix | Component |
|---|---|
| `[Spawner]` | spawning agents and wiring the other components |
| `[Sidecar]` | per-agent sidecar: enforcement, delivery, wake-up, turn locks |
| `[Steering]` | human observation and steering bridges |
| `[Bus]` | NATS and JetStream client access: streams, consumers, KV |
| `[Broker]` | NATS server administration, permissions, topologies |
| `[Credentials]` | task credentials and the credential proxy |
| `[Runtimes]` | running agents: in-process, subprocess, MicroVM |
| `[Bridge]` | the agent-facing bridge: stdio MCP, Unix socket, vsock |
| `[Contract]` | the spawn contract, subject naming, envelope, wire protocol |
| `[Docs]` | README, AGENTS.md, CONTRIBUTING.md |
| `[CI]` | workflows and automation |

Check existing issues before opening a new one.

## Security

Do not open a public issue for a security problem, such as a way to bypass a
communication boundary or reach credentials from an agent sandbox. Report it
privately as described in [SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the
[MIT License](LICENSE).
