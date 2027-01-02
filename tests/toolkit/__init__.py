"""Reusable test plumbing: fixtures, local peers, captures, and assertions.

Toolkit first: a test holds only its scenario. When it needs plumbing that
does not exist, add it here, then write the test with it. Search here before
building anything.

What to start with:

| The test is about | Start with |
| --- | --- |
| MicroVM telemetry | `vm.peer` for control/guest sockets, `provider` for scripted wire responses and open streams, `otlp` for collector failures, `vm.host_loss` for host loss and `vm.live` for opt-in wire comparison using `vm.tap` and `vm.reference`. |
| A pure contract, schema, or settings rule | No broker. `tests.toolkit.messages` and `tests.toolkit.checks` when the wire is involved. |
| Bus publish, subscribe, or request | `nats_server` and `connections`. |
| JetStream streams, consumers, or KV | `jetstream_server` and `jetstream`. |
| Replicated JetStream | `cluster` for node lifecycle, `decisions` for CAS, `latency` for delivery and `jetstream` for the qualification runner. |
| Host admission | `hub` for TLS and users, `admission` for the two physical host roles. |
| Issued NATS permissions | `tests.broker.kit` on a real server. |
| Public spawn, send, wait, or durable delivery | `mesh`, and `Participant` for an in-process agent. |
| Hold a real broker delivery, publish acknowledgement, drop a later stream info reply, or observe broker exit | `broker_relay` in `tests.toolkit.meshes`. |
| Sidecar Unix protocol with broker grants | e2e `sidecars` and `WirePeer`. |
| Bridge requests against a sidecar socket | bridge `peer`. |
| Handshake or read faults a real server will not show | `tests.toolkit.peers`. |
| Broker start or stop failures | `idle_executable`, `silent_executable`, `stubborn_executable`. |
| Installing or finding the pinned broker | `managed_broker` in `tests.toolkit.managed`. |
| Pause a task at a SQLite commit | `tests.toolkit.journal.during_commit` releases the gate and joins the task. |
| Lost acknowledgements, guard misses and journal readback | `tests.toolkit.journal`. |
| Retained task decisions | `history.CheckedHistory` verifies every prefix. Build proposals with `first_claim` and `send_entry`, `history.guards` for independent clients and `history.transfer` for a real handoff. Pass `wake=` when the claim is a wait rather than a start. Use `meshes.retained_mesh` and `history.retained_team` for live turns, `before_receipt` or `hold_receipt` to delay send confirmation, `wait_for_history` for committed evidence and `harnesses.wait_for_ask_error` for the CLI result. |
| Retained grants and child reservations | `history.remote_turn` for a live proxy, `history.gated_guard` to pause an append or lose its acknowledgement, and `history.creation` for a child reservation. |
| Check task replay and expiry | `assert_replayed` and `assert_expired_delivery` in `tests.toolkit.conversations`. |
| Task journal or credentials store | `journal_url`. |
| Credential grants against OpenShell | credentials `harness`. |
| Provider keys injected through the trusted proxy | `provider_peer`, recorded requests and guest socket helpers in `tests.toolkit.provider`. |
| Live VM teardown and process exit | `tests.toolkit.vm.teardown` and `tests.toolkit.vm.check`. |
| MicroVM member preparation with no image builder | `failing_docker` and `codex_settings` in `tests.toolkit.placements`. |
| In-process telemetry | `pytest_plugins = ["tests.toolkit.telemetry"]` and `recording`. |
| OTLP export from a host process | `tests.toolkit.otlp.receiver` and `host_process`. |
| Slack steering | `SlackPeer`. |
| A deadline | `Clock` or `loop_clock()`. |
"""
