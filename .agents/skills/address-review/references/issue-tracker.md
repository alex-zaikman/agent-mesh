# Issues and trackers

Shared by `plan-issue`, `pr-review`, and `address-review`. "Issue" means the
tracked work item, whatever its tracker calls it: issue, ticket, story, task.

## Choose the tracker

Take the first that applies, and say which one is in use:

1. **A tracker the user or the repository's own instructions name.** Use the
   tool this session has for it, a CLI or a connected tool, and check its help
   or schema before calling it. Without such a tool, ask the user to paste the
   issue, and treat the run as local.
2. **GitHub Issues**, when the repository is hosted on GitHub and `gh` is
   signed in.
3. **Local Markdown**, when there is no tracker or no access to one.

Do not infer a tracker from the look of an issue key. A reference the chosen
tracker cannot resolve is a question for the user, not a guess.

## Read an issue

Read the description and the comments: acceptance criteria often live in the
comments.

- **GitHub:** accept an issue URL, `#123`, or a bare number; `owner/repo#123`
  names an issue in another repository. Read it with
  `gh issue view <n> --json number,title,body,state,labels,comments,url`.
- **Another tracker:** its read call for the description and the comments.
- **Local:** the Markdown file the user points at, or the text they paste.
  With neither, the user's stated task is the issue: restate it and have the
  user confirm it.

## Find the issue behind a pull request

- **GitHub:** the pull request's closing references
  (`gh pr view <n> --json closingIssuesReferences`), or an issue number or URL
  in the branch name, title, or description.
- **Another tracker:** its issue key or URL in the branch name, title, or
  description.
- **Local:** a file path the description names.

None findable → say so in the report and work from the pull request's
description and diff.

## File a follow-up issue

Draft it, get the user's OK, create it, and report its URL or path.

- **GitHub:** `gh issue create`.
- **Another tracker:** its create call.
- **Local:** a new Markdown file, placed by the rule below.

## Local files

Put a local issue or plan where the user or the repository's own instructions
say. Otherwise ask once where to save it; until that is answered, keep it in
the scratch location and report its full path. Never add one to the
repository's tracked files unasked.
