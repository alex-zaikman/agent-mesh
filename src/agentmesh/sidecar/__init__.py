"""The trusted daemon that runs beside each agent.

Enforces the contract on every send, delivers messages, serves the bridge,
wakes the agent, holds the turn lock, sends heartbeats during long turns, and
stops message loops.
"""
