# Team MicroVM

A sandboxed Claude, Codex, and Claude team. Lead asks developer, then reviewer, and prints the reply.

    agent-mesh setup
    just microvm-harness-image
    export CODEX_API_KEY=...
    export ANTHROPIC_API_KEY=...
    python examples/team_microvm/main.py

Requires Apple silicon and Docker. `OPENAI_API_KEY` may stand in when `CODEX_API_KEY` is unset. Run from the repository root so `examples/team_microvm/echo-skill` resolves. Talk topology is named `peers=`.

Expect `ok: gnirts a esrever`.
