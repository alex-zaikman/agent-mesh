---
name: stacked-prs
description: Use GitHub's native stacked pull requests (`gh stack` CLI), checking the live GitHub docs first because the feature is new and still changing. Use during any git or PR work in a GitHub repo where a stack may apply, even if the user never says "stack" - a large diff or branch about to become one PR, a new branch cut from an unmerged feature branch or open PR, a PR whose base is not the default branch, work that depends on an unmerged PR, or rebasing, retargeting, reordering, or merging a chain after the bottom PR merged or review feedback lands low in it. Also use when the user mentions stacked PRs, "gh stack", PR chains, or dependent PRs, or hits a `gh stack` error. Skip for a single independent PR, cross-fork PRs, non-GitHub remotes, or PR chains owned by another stacking service such as Graphite, ghstack, or spr.
---

# Stacked PRs

Read [workflow-runtime.md](references/workflow-runtime.md) for available tools and
authorization. Use the current runtime's web access for the docs below. Without web access,
say so, use `gh stack <command> --help` for syntax, and ask before any action
that publishes.

GitHub's stacked PRs are generally available, but each `gh stack` release still
changes commands, limits, and API behavior. The docs below are the single source
of truth. This skill decides when to stack and how to work safely; it
deliberately does not restate command syntax, which would go stale.

GitHub also ships its own `gh-stack` agent skill, which holds the exact
non-interactive command forms; the quickstart has its install command. When it
is installed, use it for how to run a command, and this skill for whether to
stack and what needs the user's approval.

## Docs

Start from the landing page; it lists the current sub-pages if any moved.

| Need | Page |
|---|---|
| Landing and sub-page index | https://docs.github.com/en/pull-requests/how-tos/stacked-pull-requests |
| Concepts and where stacks work | https://docs.github.com/en/pull-requests/get-started/about-stacked-prs |
| Rules: trunks, protections, merge requirements and methods, merge queue, auto-merge, linear history | https://docs.github.com/en/pull-requests/reference/stacked-pull-requests |
| Install, prerequisites, first-stack walkthrough | https://docs.github.com/en/pull-requests/get-started/stacked-prs-quickstart |
| Commands, flags, worktrees, environment variables, exit codes | https://docs.github.com/en/pull-requests/reference/stacked-prs-cli-commands |
| Creating a stack; turning existing PRs into one | https://docs.github.com/en/pull-requests/how-tos/create-pull-requests/creating-stacked-pull-requests |
| Lower-layer changes, rebasing, restructuring, unstacking, syncing after merges, diverged stacks | https://docs.github.com/en/pull-requests/how-tos/create-pull-requests/managing-stacked-pull-requests |
| Addressing review feedback anywhere in a stack | https://docs.github.com/en/pull-requests/how-tos/review-pull-requests/reviewing-stacked-pull-requests |
| Merging all or part of a stack | https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests |
| CI cost and stack metadata in workflows | https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/optimizing-ci-for-stacked-pull-requests |
| REST, GraphQL, and webhooks | https://docs.github.com/en/pull-requests/reference/stacked-pull-requests-apis-and-webhooks |
| Branches managed with Jujutsu, Sapling, or git-town | https://docs.github.com/en/pull-requests/reference/use-other-tools-with-stacked-pull-requests |
| Org rollout and merge-endpoint caveats | https://docs.github.com/en/pull-requests/tutorials/roll-out-stacked-prs |

Fetch only the pages the task needs, on every invocation. Search summaries
can omit flags; for exact syntax, run
`gh stack <command> --help`, which reflects the installed extension. If docs,
`--help`, and this skill disagree, trust `--help` for syntax and the docs for
behavior, and tell the user this skill needs an update.

## Decide: stack or not

- **Stack** when a change is too big to review at once and splits into layers
  that each make sense alone, or when new work needs code from a PR that has not
  merged yet.
- **Single PR** when the change is small or one concern.
- **Wait or split instead** when the new work is independent and only touches the
  same files as an open PR. A stack merges bottom-up only, so stacking couples
  the two PRs for no gain.
- **Cannot stack**: two PRs that both depend on the same parent (a stack is one
  linear chain, so parallel work needs separate stacks), or branches across
  forks. Re-check both limits in the rules page.
- **Other local tools**: branches managed with Jujutsu, Sapling, or git-town can
  still become a native stack without `gh stack` tracking. See the other-tools
  page.

A stack can land on any branch, such as a release branch, not only the default
branch. State the choice and why before acting.

## Notice stack opportunities during any git work

This skill can be pulled in mid-task (opening a PR, cutting a branch, rebasing),
where the user did not ask about stacking. Keep that path cheap: do a local
check first and load the docs only once a signal is real and the user wants to
pursue it.

Signals, all readable with plain `git` and `gh pr list`:

- The branch is cut from, or contains the head of, another branch that has an
  open unmerged PR.
- An open PR's base is a feature branch rather than the default branch. The user
  has a hand-made stack; offer to adopt it.
- The diff spans several concerns that could each be reviewed alone.
- The parent PR just merged (especially squash) and the child branch needs
  retargeting or rebasing.

With a signal, say so in one line and offer to stack. Do not take over the task
or restructure branches unasked. With no signal, or a non-GitHub remote, a
fork-based workflow, or another stacking service already in use, carry on with
the original task and say nothing about stacking.

## Workflow

1. **Load docs** for the task, per the table above.
2. **Preflight.** Compare `gh --version` with the minimum in the quickstart and
   check `gh extension list` for `gh-stack`. Compare the extension's version
   with its latest release: an old one lacks commands and fixes the docs
   describe, so offer the documented upgrade. Confirm the remote is the user's
   repository rather than a fork. If the extension is missing, obtain any
   installation authorization not already provided.
3. **Read state before changing it.** Run `git status`, note the current branch,
   read the stack with `gh stack view --json`, and list open PRs for the
   branches involved. If branches already have PRs, adopt them with the
   documented adopt path rather than recreating them, which would lose review
   threads.
4. **Act with the documented commands, non-interactively.** An agent's shell has
   no usable prompt: some commands open a full-screen screen and hang, others
   skip their confirmation and act on the whole stack. Pass explicit targets and
   the documented non-interactive flags, checked with `--help`. Restructuring
   with `modify` is interactive only; hand it to the user, or use the documented
   unstack-and-recreate path.

   Local-only steps (init, add, view, navigation) need no confirmation. Ask
   first before anything that publishes or is hard to undo: push, submit, link,
   sync (force-pushes rebased branches), merge, unstack. Reuse authorization
   already provided for the action; do not ask again as part of an authorized
   fix-and-push workflow.
5. **Merge only what was named.** Merging a PR also lands every unmerged PR
   below it, as one all-or-nothing operation, and without a prompt the merge
   command takes the whole stack. Merge requires an instruction naming the PR to
   merge up to. Pass that PR explicitly and state the full set that will land
   before running it. Use the stack merge command, not `gh pr merge`, which
   cannot merge a stack.
6. **Report** the stack as bottom-to-top branches with PR links and status, and
   flag anything left for the user (drafts to mark ready, conflicts to resolve).

## Behavior to plan around

Re-check each of these in the docs before relying on it.

- **After a merge**, GitHub retargets and rebases the remaining PRs itself, but
  local branches stay stale until the documented sync. A stack whose PRs have
  all merged is complete: new branches on top start a new stack.
- **Linear history** is required to merge. A push to a lower branch or a moved
  trunk breaks it until a cascade rebase, run locally or with the website's
  Rebase stack button.
- **Signed commits**: the docs currently disagree on whether the website's
  rebase signs its commits. If the repository requires signatures, rebase
  locally, which follows the user's own Git signing configuration.
- **Diverged stacks**: when the local and remote stacks each have changes the
  other lacks, sync cannot choose for a non-interactive shell and changes
  nothing. Show the user both chains and let them pick the source of truth.
- **CI and protections**: every PR in a stack is checked against the trunk's
  rules and runs the trunk's CI, not only the bottom one. See the CI page before
  adding layers to an expensive pipeline.

## Conventions

- **Branch names for issue work** include the issue number or key. For a
  GitHub issue, create the branch with `gh issue develop <number>` so it is
  linked to the issue, then adopt it into the stack per the docs.
- **Mid-stack review comments**: fix on the branch that owns the commit, then
  use the documented cascade rebase so branches above it stay consistent.
- **Merge tooling**: any bot, script, or ChatOps merge must use the merge API the
  rollout page names. Legacy merge endpoints cannot merge a stack.
