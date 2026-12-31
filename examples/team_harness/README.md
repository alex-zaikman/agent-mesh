# Team harness

<img src="../../assets/avatars/tachles-packet-256.png" width="128" alt="Three agents watch a red packet zip across a direct line.">

A three-agent team of Claude, Codex, and Cursor. Lead asks developer, then reviewer, and prints the reply.

    tachles setup
    export CODEX_API_KEY=...
    export ANTHROPIC_API_KEY=...
    export CURSOR_API_KEY=...
    python examples/team_harness/main.py

`OPENAI_API_KEY` may stand in when `CODEX_API_KEY` is unset. Run that command from the repository root so `examples/team_harness/echo-skill` resolves. Talk topology is named `peers=`.

Expect `ok: gnirts a esrever`.
