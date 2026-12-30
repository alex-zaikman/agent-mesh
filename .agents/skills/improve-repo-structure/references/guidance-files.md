# Writing and keeping good Markdown guidance

Read this when the work touches a repository's Markdown: README, contributor guide, agent guidance (`AGENTS.md`, `CLAUDE.md` and similar), or per-area notes.

## Contents

1. Start from the reader
2. A small fixed set of files, each with one job
3. What belongs in guidance, and what does not
4. How to write it
5. Moving and trimming existing guidance
6. Keeping it true
7. A quick review checklist

## 1. Start from the reader

For every file, answer two questions before writing: **who reads this, and when?**

- A file that is loaded into every agent session, or that every newcomer reads first, is paid for on every task. Treat its length as a budget. Measure it in bytes or lines, and write the number down.
- A file read only when someone works in one area or does one task can be longer, because only the people who need it pay.

Most bloated guidance comes from putting on-demand material in an always-read file. The fix is rarely to delete the rule; it is to move it to where it applies.

## 2. A small fixed set of files, each with one job

Use the names the ecosystem and tools already look for, and give each one job. A typical set:

| File | Reader | Holds |
|---|---|---|
| `README.md` | Someone deciding whether and how to use the project | What it is, how to install and run it, a first example, where to go next |
| `CONTRIBUTING.md` | A person about to change it | How to set up, the workflow, CI and release, how to get a change merged |
| Root agent guidance (for example `AGENTS.md`) | Anyone, human or agent, working in the code | A "where things are" map, the rules the code cannot show, the commands to build, test and lint, what to check before finishing |
| Per-area guidance beside the code | Someone working in that area | Only that area's rules and its key files |
| Reference comments in code (docstrings and the like) | Someone calling an API | What it does and how to call it |

Notes:

- If two tools want the same guidance under different file names, keep one real file and make the other an import or a link to it. Two copies drift.
- Do not add a new top-level Markdown file for a topic that fits one of these. A new file is one more place to look.
- Generated files such as a changelog are produced by tooling; do not edit or reorganize them by hand.

## 3. What belongs in guidance, and what does not

**Belongs:** what a capable reader could not work out from the code in reasonable time.

- The map: what lives where, and the exceptions to the naming pattern.
- Rules with their reason: "do X, because Y". The reason lets a reader apply the rule to a case you did not foresee, and tells a later editor when the rule can go.
- Decisions that look wrong but are deliberate, so nobody "fixes" them.
- Commands that are exact and work when pasted.
- Where to start for common changes.

**Does not belong:**

- What a type, a test, a config file or a directory listing already shows. It will go stale and the code will not.
- History: what changed, what used to be true, progress logs, "recently", dates of past work. Keep required history in its designated location.
- Plans, design notes for finished work, status reports, meeting notes, and summaries an agent wrote about its own session. Follow the repository’s retention rules for these records.
- The same rule in a second place. Link to its owner instead.
- Praise, motivation and general advice that applies to any project.

## 4. How to write it

- **Lead with what the reader needs to do or know.** Put the rule first, the reason after.
- **Make it scannable.** Use headings named for what someone would search for. Use a table when the reader looks something up by key (what I need → where it is). Use a numbered list only when order matters.
- **Be specific.** A real path, a real command, a real name. "Keep helpers organized" teaches nothing; "a fake of the platform goes in `tests/support/fakes/`" does.
- **Short sentences, plain words, imperative mood** for instructions.
- **Explain, do not shout.** A rule with its reason works better than capitals and "never". Keep absolute words for the few things that really are absolute.
- **Link with relative paths** to files and sections in the repository, so they work in any checkout and a guard can check them.
- **One example beats a paragraph**, as long as the example is real and still true.

## 5. Moving and trimming existing guidance

When slimming an overgrown file:

1. **Measure first** and record the size, so the result is a number.
2. **Sort every section** by who needs it and when: always, or only for one area or task.
3. **Move on-demand sections to where they apply**, verbatim, in one commit per destination. Moving and rewording together makes it impossible to see whether a rule was lost.
4. **Leave a one-line pointer** where a reader might still look.
5. **Then merge duplicates**: pick the owner, keep the best wording there, and replace the other copies with links. If the copies disagree, find out which is true from the code or CI before choosing.
6. **Only then tighten wording**, as its own commit.
7. **In each commit message, list what was removed and why**, so a reviewer can check nothing needed was dropped.

## 6. Keeping it true

Guidance that is wrong is worse than none, because people trust it.

- **Check every stated fact against the code and CI** when you touch a file: paths, commands, job names, version numbers, which checks run where.
- **Update guidance in the same change** that moves or renames what it describes.
- **Guard what a machine can check**:
  - a size limit on always-read files, with the instruction to shorten before raising the limit;
  - every relative link and path in the map resolves;
  - every top-level package or folder appears in the map;
  - commands or code snippets in the docs are run, or at least parsed, by a test where practical.
- **Prefer a guard to a sentence.** A rule nobody enforces is a suggestion.

## 7. A quick review checklist

- Does each file have one reader and one job?
- Is the always-read file within its budget?
- Is each rule stated once, where it applies, with its reason?
- Would a newcomer find a given thing from the map on the first try?
- Is every path, command and fact true today?
- Does current guidance point to retained records where needed without repeating them?
- Do guards cover size, links and the map?
