# Clearing out what does not belong in the repository

## Check ownership and retention first

Read the repository's guidance before listing candidates. Preserve decision records, frozen plans, archives and audit material according to local rules. In a knowledge repository, historical records can be the product. Leave anything with unclear ownership or retention in place until the owner clarifies.

## What to look for

- **A `docs/` folder, or folders like it** (`notes/`, `design/`, `plans/`, `rfcs/`, `wiki/`): plans, design notes for work already finished, architecture write-ups nobody updates, migration logs, meeting notes.
- **Loose Markdown from past work**: `PLAN.md`, `NOTES.md`, `TODO.md`, `SUMMARY.md`, `REVIEW.md`, `MIGRATION.md`, dated reports, and summaries an agent wrote about its own session.
- **Scratch and one-off files**: experiment scripts, pasted logs, sample outputs, patch files.
- **Committed output**: build results, coverage reports, caches, generated files that the build recreates.
- **Binaries and sample data** that could be fetched or generated when needed.
- **Copies and leftovers**: `old/`, `backup/`, `*.bak`, `*_v2`, `copy of`, large commented-out blocks.
- **Tooling nobody uses**: config for tools that were dropped, dead CI workflows, scripts nothing calls, second lockfiles.
- **Stale examples** that no longer run.
- **Editor and operating-system files.**

## Sort before deleting

List every candidate, then put each in one of five groups. Do not delete while still discovering.

| Group | What it is | What to do |
|---|---|---|
| **Published or consumed** | A documentation site, files a build or a website reads, anything linked from outside | Keep. It is a product, not clutter. Tidy it under its own rules. |
| **Kept on purpose** | Decision records, and any history the repository's rules or its owner say to retain | Preserve it. Leave frozen records untouched. |
| **True and needed** | A rule, decision or how-to that is still correct and found nowhere else | Move the content to its owner (the guidance file for that area, a code comment, the contributor guide), then remove the original. |
| **History** | Plans and notes for finished work, old reports, past migrations, that nothing says to keep | Verify the record is recoverable and propose removal for owner review. |
| **Regenerable or unused** | Build output, caches, dead scripts and configs, fetchable data | Verify regeneration or lack of use before proposing removal. |

## Delete safely

- **Look inside before removing anything you did not create.** A name is not proof of what a file is.
- **Show nothing depends on it.** Search for the path and the file name as text in code, configs, CI, package manifests and other docs. Check whether a build, a site generator or a published package includes it.
- **Agree the list with the owner first.** Show the five groups with counts and the notable items, and get a yes before deleting. Ask specifically about anything published, anything large, and anything they did not mention.
- **Rescue first, delete second**, as separate commits: one that moves the content worth keeping to its owner, one that removes the rest. The second commit should be pure deletion, so it is trivial to review and to restore from.
- **Fix what pointed at it**: links, references in guidance, CI steps.
- **Say in the commit what was removed and why**, grouped as above.

## Keep it from coming back

Follow the repository's policy for working notes. Ignore reproducible output where appropriate. Add a guard only for a recurring problem with a clear rule.
