# Team MicroVM mixed

A Python lead with sandboxed Codex and Claude peers. Same edges as team_ask. Lead asks developer, then reviewer, and prints the reply.

    agent-mesh setup
    just microvm-harness-image
    export CODEX_API_KEY=...
    export ANTHROPIC_API_KEY=...
    python examples/team_microvm_mixed/main.py

Requires Apple silicon and Docker. `OPENAI_API_KEY` may stand in when `CODEX_API_KEY` is unset. Talk topology is named `peers=`.

Expect `ok: gnirts a esrever`.
