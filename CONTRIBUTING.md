# Contributing to Tachles

![Five agents watch a packet pass between two peers.](assets/headers/tachles-cover-1500x500.png)

Thank you for your interest in Tachles. This guide covers how to propose
changes and what a change needs before it lands.

## Before You Start

Open an issue before writing code for anything beyond a small fix. The design
is still settling, and an issue lets us agree on the approach first.

Read [README.md](README.md) for an overview and [AGENTS.md](AGENTS.md) for the
engineering rules. AGENTS.md is written for coding agents, but it is the
authoritative rule book for human contributors too.

## Running an installed package

Use a fresh environment when switching from a development checkout.
The installer has pinned archives for Linux and macOS on arm64 and x86-64.
The release matrix covers Linux x86-64 and Apple silicon macOS. Setup
keeps verified files under `~/.local/share/tachles`. The SDK never
downloads a broker. Pass an executable path to `ServerConfig(executable=...)`
or use the demo’s `--nats-server` option for an offline installation.

The base package supports local messaging, teams and JetStream state and
files. The `mcp` extra provides `tachles-mcp` and scripted harness
integration. Install the [Acme adapter](examples/acme) separately.
The `otel` extra exports traces, metrics and logs over OTLP/HTTP.
The `slack` extra supports thread replies and owner decisions. Only
authorized launches get the approval tool. Local tests use a Slack peer
and separate remote worker processes with direct and leaf TLS connections
to a local hub. They do not qualify a live workspace or two remote hosts.
The `postgres` release check loads the driver only.

The `openshell` extra needs a supervised Docker gateway. Keep the task
journal, credential store and worker state private and persistent.
Reconcile interrupted workers before reuse. Give each worker its own
volume and require fresh approval on every profiled turn. Store only
non-secret hints there. The supervisor must revoke access before stopping
the sandbox and quarantine unresolved cleanup.

Generate the schema with `tachles.contract.protocol.wire_schema()`.
`TACHLES_WIRE_UNKNOWN_FIELDS` defaults to `reject`. Choose `ignore`
to tolerate additional fields. `TACHLES_WIRE_IO_TIMEOUT` and
`TACHLES_WIRE_WAIT_TIMEOUT` each default to 30 seconds.

## Development Setup

### Prerequisites

- Git
- [uv](https://docs.astral.sh/uv/), which manages Python and dependencies
- [just](https://just.systems), the command runner

### Getting Started

```bash
just install   # the project, dev tools, git hooks, and the pinned nats-server
just check     # every check; run it before each commit
```

The `justfile` is the single source of truth for commands. Run `just` to list
them.

Tests run against a real `nats-server`. `just install` downloads the pinned
version into `.tools/` and checks it against a checksum pinned in the
repository, so you do not install the server yourself. It needs network
access once per clone or worktree.

### Qualify two physical hosts

Use the [qualify-admission recipe](justfile) on an isolated Core NATS bus.
The operator runs the [pinned server](src/tachles/broker/installer.py)
independently of both machines. Only the broker accepts incoming connections.
Block inbound connections on A and B. Do not use a live relay or a guest.

**Operator setup.** Verify who controls each machine. Provision the broker
address, its dedicated CA and a different random password per host over an
authenticated private channel. Use owner-only files outside the checkout.
Keep the server key and verifiers on the broker machine. In a private staging
directory put only the bcrypt outputs in `alpha.bcrypt` and `beta.bcrypt`.
Use [NATS CLI v0.5.2](https://github.com/nats-io/natscli/blob/v0.5.2/cli/server_mkpasswd_command.go)
interactive `server passwd` with `PASSWORD` unset. Keep passwords out of
arguments, history and logs.

Use action `render` with that directory. It stages `both.conf` and
`survivor.conf`. Start with a private copy of `both.conf` named
`active.conf` alongside the server configuration. Set `include ./active.conf`,
require [TLS](https://docs.nats.io/learn/security/encryption) after INFO
with the advertised name in the certificate SAN, and enable `debug` for
connection IDs. Keep tracing, anonymous access and monitoring ports off.
Restrict the listener to these hosts. Test the complete staged configuration
with the server's `-t` check before startup and each reload.

**Host setup.** The recipe takes an action and a local TOML path. Use
`mode = "direct"`, `hub` (DNS name and port), `ca` and `password_file`
(absolute paths). Set `host` and `peer` to `alpha` and `beta` on A,
reversed on B. Both connections disable automatic reconnect.

1. Start `survive` on B. After it reports readiness, start `initiate` on A.
   Choose `exit` after the exchange. Confirm process exit before pressing
   Enter on B. Wait for B's round trip before restarting A with `stay`.
2. At the rotation prompt, provision a fresh A password and replace only
   its verifier. Render again. Install the new `both.conf` and reload as
   described below. Wait for A's old login refusal. Advance B, then resume
   A with its updated password file.
3. At the removal prompt install `survivor.conf` and reload. Wait for A's
   refusal and exit before advancing B. Verify B's original connection
   still responds and a fresh B login works. Leave A revoked.

**Required evidence.** Client output alone cannot establish broker denials.
Before each reload check fresh publish and subscription violations for each
host's reversed permissions against its user, exact subject and connection
ID. Confirm the allowed echo. Verify explicit refusals for an unknown user
and for each host using its own password under the other name.

Replace the active include atomically, mark the private log and send SIGHUP
to the broker. Between the authorization change and reload completion,
match A's active ID to an authentication error on rotation or
[`Client connection closed: Client Closed` on removal](https://github.com/nats-io/nats-server/blob/v2.15.3/server/reload.go#L2485-L2499).
Require a separate refused login and the same B ID throughout. Stop on
failed reload, unexpected loss or missing evidence. Reconcile live access
before repeating. Never restore retired credentials or load an empty list.

Record the run ID, revision, actual versions, distinct physical host aliases,
independent broker lifetime, inbound restrictions, ordered checkpoints and
sanitized outcomes in the issue or PR. Omit raw logs, paths, endpoints,
credentials, hashes and payloads. Stop the test service before deleting
remaining test material. Local tests alone do not qualify physical hosts.

### MicroVM Setup

The optional [MicroVM runtime](src/tachles/spawner/microvm.py) requires an
Apple silicon Mac, a logged-in desktop session for launchd, and Docker with
BuildKit and Linux ARM64 support for image preparation. These requirements apply
only to the optional VM workflow.

1. Use the [microvm-image recipe](justfile) with no arguments to build the
   [sample agent](tests/toolkit/vm/sample.py). The first build needs network
   access for vfkit, the Linux kernel, the builder image and Python packages.
   The [builder](docker/microvm/build) runs Debian’s `dracut-install` inside
   Docker to collect the guest drivers and private Python libraries. It checks
   the interpreter in the staged root before copying the application.
2. Run the [qualify-microvm recipe](justfile) with that image. It starts real
   guests, checks message routing and interrupts test processes to verify
   cleanup. It uses local NATS and requires no provider credentials.
3. For your own command, pass a curated Linux ARM64 application directory
   to the image recipe. Its contents appear under `/app`. Include the command
   and its dependencies. Use the `microvm-workspace` recipe with a separate
   input directory and output image path for each agent.

The [live example](tests/toolkit/vm/check.py) shows how to configure
`MicroVM` for `Mesh.spawn`. Supply the workspace image and the `vfkit`,
`kernel` and `initrd` files from `.tools/m19/`. Start `argv` with the absolute
path to the executable inside the guest. Give each logical agent its own
private state directory and reuse it on restart.

Only package non-secret inputs. The preparation step rejects links, hidden
entries and special files, but cannot detect secrets in file contents.
The guest reads the wake from stdin and runs in `/work`, a disposable copy of
the read-only `/input` disk. Return results through the wake-only MCP shim
at `/bin/tachles-mcp`. The VM has no network adapter or credential profiles.

If cleanup is interrupted, reopen the same state or call `reconcile(agent)`.
Missing proof of shutdown blocks replacement. Preserve the state until a
trusted operator verifies that the original VM has stopped.

### Code Layout

The code lives in `src/tachles/`, one package per concern. AGENTS.md
describes each package and the dependency rules between them, which
`just check` enforces.

### Agent Skills

The repository ships coding-agent skills from
[alex-zaikman/skills](https://github.com/alex-zaikman/skills) and
[alex-zaikman/takdiff](https://github.com/alex-zaikman/takdiff),
pinned in `skills-lock.json`. They live in `.agents/skills/` (Codex), and
`.claude/skills/` links to them (Claude Code). They also hold the code and
test conventions this project follows. A fresh clone already contains them;
to restore, check, or update them:

```bash
npx skills install   # restore what skills-lock.json lists
npx skills check     # see what changed upstream
npx skills update    # update, then review and commit the diff
```

The knowledge skills use a separately installed CLI. After cloning or
updating the skills, run the `uv tool install` command in
[knowledge-publish](.agents/skills/knowledge-publish/SKILL.md) to install
the matching version. Check it with `takdiff --version`.

Do not edit files under `.agents/skills/` here. Propose skill changes in
the source repository named for that skill in `skills-lock.json`.

## Design Invariants

A change must keep the
[design invariants in AGENTS.md](AGENTS.md#design-invariants). If it cannot,
raise it in an issue first.

## Code and Tests

Code follows the
[code conventions](.agents/skills/code-conventions/SKILL.md) and tests follow
the [test conventions](.agents/skills/test-conventions/SKILL.md). The
project's own test rules, such as where tests live and testing against a real
`nats-server`, are in [AGENTS.md](AGENTS.md#testing).

## Commits and Pull Requests

Use [Conventional Commits](https://www.conventionalcommits.org/) for commit
messages and pull request titles:

```
type(scope): description
```

**Types:** `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`,
`chore`

**Scope:** the name of the package under `src/tachles/` that the change
concerns.

A git hook checks each commit message.

**Examples:**

- `feat(sidecar): enforce can_talk_to on send`
- `fix(bus): redeliver unacked work-queue messages`
- `test(spawner): cover a listen_to subject outside the contract`

A pull request should:

1. Reference the issue it addresses, if there is one.
2. Stay focused on one change.
3. Include tests for new or changed behavior.
4. Explain why the change is needed, what it does, and its boundaries.
5. Get a review-and-fix cycle, with its cleanup pass, before it is merged,
   as [AGENTS.md](AGENTS.md#git-workflow) describes.

Pull requests are squash-merged, so the title becomes the commit on `main`.
Merging needs the code owner's approval.

## Issues

Prefix issue titles with the component they concern: the package under
`src/tachles/`, such as `[Sidecar]`, or `[Docs]` or `[CI]`. Each
package's docstring says what it owns.

Check existing issues before opening a new one.

## Security

Do not open a public issue for a security problem, such as a way to bypass a
communication boundary or reach credentials from an agent sandbox. Report it
privately as described in [SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the
[MIT License](LICENSE).
