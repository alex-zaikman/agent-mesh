---
name: improve-repo-structure
description: Audit, plan or carry out repository restructuring while preserving behavior. Use for findability reviews, reorganizing source or tests, splitting mixed concerns, removing dead code or clutter, and simplifying repository guidance such as README, AGENTS.md, CLAUDE.md or CONTRIBUTING.md. Excludes local refactors within one function, feature work and bug fixing.
---

# Improve a repository's structure

Make it easier to guess where something lives and where the next change belongs. Prefer the smallest change that helps a real task.

## 1. Survey and establish scope

Match the user's request. Start read-only.

- **Audit** — Return ranked findings after step 2. Leave the repository unchanged.
- **Plan** — Add the proposed layout, ordered changes, risks and verification for each. Stop before step 3. Write a plan file only if requested.
- **Execute** — Carry out the requested changes through step 6. Keep unrelated work intact.

Read the repository's guidance and check what it owns and retains. Exclude vendored code, generated output and migrations from layout changes.

Read [structure principles](references/structure-principles.md) before judging a layout. For repository audits and guidance work, read [guidance files](references/guidance-files.md). For cleanup, read [clearing clutter](references/clearing-clutter.md) before selecting candidates.

From this skill folder, run [survey.sh](scripts/survey.sh) with `bash scripts/survey.sh /path/to/repo`. It uses Git, awk and sort to rank nonempty tracked text in the working tree, including unfamiliar extensions and extensionless scripts. It shows up to ten entries per group.

The rankings are candidates. Check the repository’s conventions before judging source, tests, Markdown, data and configuration. Directory counts and churn cover source and test candidates only. Git attributes, paths and first-line markers filter likely generated and vendored content. Check for omissions and survey manually if needed.

Churn counts how many of the last 100 available non-merge commits touched each current path. Compare it with size and inspect what changed before prioritizing a split. Frequent edits alone can reflect normal work. Shallow history and renames can undercount.

- Review source and test rankings separately. Inspect leading files in **both**, including tests for any proposed source split. Which concerns change independently?
- Trace features to their tests, fixtures and helpers. Where is the path unclear?
- Check for duplicated logic and scattered helpers.
- Compare related modules. Which existing layout already works well?

## 2. Diagnose and prioritize

Trace common tasks. Where would a newcomer look first? Can they find the matching tests, choose a helper and place a new sibling? Apply the same questions to the proposed layout.

Flag misleading names and dependencies that cross ownership boundaries. Leave a long, coherent file alone.

Rank changes by how often they help, what could break and how much work they disrupt. Check consumers before proposing a move, including public imports, string references, package contents, CI filters, test discovery, directory-specific settings and ownership rules. Check whether paths determine logger or metric names, serialized type names or plugin IDs. Stop if the benefit is marginal.

For repository audits, inventory tracked Markdown. Read root guidance, follow imports and symlinks once, and sample the largest relevant guides. Trace setup and test instructions through the actual command definitions, required settings, sample tests and CI. Verify examples and links from the intended reader’s perspective, including public package readers. For setup and test commands, cite the required inputs and actual runner. Use **Unchecked** if you only confirmed a command exists. Check headings, prerequisites, local links, stale instructions and duplicated rules. Identify specific sections that delay the reader or belong in a task guide. Length alone never fails a document. Report which files you inspected and any gaps.

### Report format

Fill every row for a full audit. Narrow the checklist only when the user narrows the scope. Keep cells short. Repeat a row for independent failures. Sort the completed table by severity.

```markdown
**Verdict** — [Most important action or reason to stop.]

**Scope** — [Revision, sampled documents and code, what was not run.]

| Severity | Result | Check | Evidence | Suggested action |
|---|---|---|---|---|
| | | README clarity and first run | | |
| | | README brevity | | |
| | | Agent guidance brevity | | |
| | | Rule ownership and repetition | | |
| | | Links and reader access | | |
| | | Setup command accuracy | | |
| | | Test command accuracy | | |
| | | Guide navigation | | |
| | | Layout and naming | | |
| | | Separation of concerns | | |
| | | Dependency direction | | |
| | | Duplicate logic | | |
| | | Source-to-test mapping | | |
| | | Test organization | | |
| | | Shared fixtures | | |
| | | Stale or misplaced files | | |
| | | Generated and vendor boundaries | | |

**First change** — [One bounded fix for the highest priority failure.]
**Verify** — [Check to run and what must stay true.]
```

Use **Fail**, **Unchecked**, **Pass** or **N/A**. Order failures by impact. **High** blocks a common task or risks incorrect behavior. **Medium** creates recurring confusion or avoidable work. **Low** is localized friction. Follow failures with unchecked items and missing evidence, then passes and inapplicable checks. Use — for their severity. A pass requires observed evidence. Label samples. Never invent failures to fill the table.

Include measured source, matching test and guidance paths with line counts. Use churn to prioritize where relevant, copying only exact path counts from the survey’s last 100 non-merge commits. Omit unlisted counts. With no failures, omit the first change and verification.

For a **plan**, follow the table with ordered changes, destinations, risks and checks. For **execution**, use step 6 instead.

## 3. Establish a baseline

Match checks to what could change. For guidance-only edits, compare instructions before and after, verify links and documented commands, and run applicable documentation checks. Skip code and runtime checks unless the change affects executable behavior or the repository requires them.

Run the relevant checks on unchanged code. Record existing failures and flaky tests. If they prevent a trustworthy comparison, defer the affected change and continue independent work.

Add focused tests for missing coverage through public behavior, separately from the move. Confirm they pass on the original implementation. **Refresh the baseline after adding tests** so it includes them. Capture test identities, results and skips per affected job, plus the public behavior consumers rely on.

For location-dependent behavior, run the affected path before and after the move. A module can compile and export the same API while losing its template, fixture or plugin. If you cannot exercise that behavior, defer the risky move and explain the gap.

## 4. Execute one structural change

Keep one concern per commit and make sure each commit passes its applicable checks. Separate moves from behavior changes. Limit splits to necessary imports, visibility and wiring. Update affected configuration, links and guidance alongside the move.

- Preserve public paths unless the owner explicitly approves a breaking change. Document any approved migration.
- Check callers and dynamic references before removing code. For clutter, preserve retained records, confirm the deletion list with the owner and rescue needed content before deleting.
- Report unrelated defects separately. Fix one only if authorized or necessary to unblock the requested work. Isolate the fix, show a regression test failing then passing, and refresh the baseline.

## 5. Verify and review

Compare against step 3 using the repository's tools. Apply only the checks relevant to the change.

- For code moves, use a file or block diff to verify identical content. For splits, account for every difference beyond the intended imports, visibility and wiring.
- Map renamed or moved test IDs one-to-one from old to new. Compare collected, executed and skipped tests per job. Check assertions and skip conditions. Investigate missing or duplicate cases even when totals match.
- Review the diff for unintended edits. Repeat the runtime checks and compare public behavior, including initialization order, resource lookup and downstream use where relevant.
- Run the applicable full checks and authorized integration or live tests. Diagnose failures before retrying. If a suite is unavailable, exercise the closest safe local path and report what remains unverified and why.
- Use an independent reviewer when available and authorized. Provide the diff and rules without your conclusions. Otherwise review the diff yourself and label it a self-review. Check for behavior changes, weakened tests and stale references. Recheck confirmed fixes.

## 6. Report and decide whether to continue

Lead with the outcome. Use **Changed**, **Verified** and **Remaining** to summarize affected paths, checks and results at the tested revision, and anything deferred, failed or unverified. Omit empty sections.

Repeat steps 3–5 only for remaining work in scope that is worth its cost. Stop when further moves would add churn without a clear benefit.

Publish only when authorized. Follow repository rules, merge only with explicit owner approval, and verify the merged result when applicable.
