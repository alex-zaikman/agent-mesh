# Security Policy

<img src="assets/docs/tachles-blocked-600x300.png" width="300" alt="A closed red padlock stops a packet between two agents.">

Tachles exists to enforce boundaries between agents and to keep
credentials out of their reach. A flaw in either is a security issue, and
reports are welcome.

## Supported Versions

There is no release yet. Until there is, only the latest commit on `main` is
supported.

## Reporting a Vulnerability

Do not report security problems in a public issue, pull request, or
discussion.

Report them privately through GitHub: open the repository's **Security** tab,
go to **Advisories**, and click **Report a vulnerability**. Only the
maintainer sees the report.

Please include:

- what an attacker can do, and from which position (inside an agent sandbox,
  as a peer on the bus, or on the network);
- the steps or a minimal setup that reproduces it;
- the commit or version you tested.

This is a solo-maintained project, so responses are best effort. You will get
an acknowledgement, then updates as the issue is confirmed and fixed. Please
give the maintainer a reasonable chance to release a fix before disclosing
the issue publicly; you will be credited unless you prefer otherwise.

## Scope

In scope: any way to break the guarantees Tachles makes, such as:

- sending to or subscribing on a subject outside an agent's `can_talk_to` or
  `listen_to`;
- sending messages that appear to come from another agent;
- reading NATS credentials, master secrets, or another agent's task
  credentials from inside an agent sandbox;
- task credentials that outlive their task or exceed their scope;
- using the sidecar's bridge (stdio, Unix socket, vsock) to reach the host
  beyond what it exposes;
- message loops or wake-ups that bypass loop prevention or turn limits.

Out of scope:

- vulnerabilities in NATS, a hypervisor, or another dependency itself:
  report them to that project. A report that Tachles configures or uses
  one unsafely is in scope;
- an agent misbehaving within its own allowed boundary, for example after a
  prompt injection, when it cannot exceed its contract;
- deployments that disable the enforcement Tachles provides.
