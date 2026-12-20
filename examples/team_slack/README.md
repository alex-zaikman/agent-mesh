# Team Slack

A three-agent local team steered from an owner Slack DM. Lead asks developer, then reviewer, and the entry reply is posted to that thread.

    pip install 'agent-mesh-kit[slack]'
    agent-mesh setup

Set `SLACK_APP_ID`, `SLACK_WORKSPACE_ID`, `SLACK_OWNER_ID`, `SLACK_APP_TOKEN`, and `SLACK_BOT_TOKEN`, then:

    python examples/team_slack/main.py

Wait for `Slack team ready. Send the bot a DM.`, then send the bot a DM. Expect `ok: gnirts a esrever` in that thread.
