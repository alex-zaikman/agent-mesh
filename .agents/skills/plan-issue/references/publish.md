# Publishing the plan

Used by Phase 8 once the plan file is final, Implementation Prompt included.
Publish the plan where the issue lives, on the tracker chosen per
[issue-tracker.md](issue-tracker.md). One plan per issue: a new run replaces
the earlier plan and never leaves a stale duplicate.

## GitHub Issues

GitHub has no API for attaching a file to an issue, so the plan is one comment
on the issue.

1. Build the comment body in a scratch file: the marker line
   `<!-- plan-issue:plan -->`, the heading `Plan: #<number> — <issue title>`,
   then the plan file's content. GitHub hides the marker when rendering.
2. Publish it:
   - no prior plan →
     `gh issue comment <number> --body-file <file>`;
   - a prior plan comment → replace its body with
     `gh api -X PATCH repos/{owner}/{repo}/issues/comments/<comment id> -F body=@<file>`.

   A prior plan is the comment whose body starts with the marker. Find it with
   `gh api --paginate repos/{owner}/{repo}/issues/<number>/comments`.
3. A comment holds at most 65,536 characters. If the plan is longer, publish
   the Implementation Prompt as a second comment under the marker
   `<!-- plan-issue:prompt -->`, handled the same way, and link it from the
   plan comment.
4. Add a single `Plan: <comment URL>` line to the issue description, or update
   that line in place if a prior run added one, with
   `gh issue edit <number> --body-file <file>`. Leave the rest of the
   description unchanged.

## Another tracker

1. Attach the plan file to the issue when the tracker supports attachments,
   named `plan-<issue key>.md` and titled `Plan: <issue key> — <issue title>`.
   Otherwise post it as one comment that starts with that title.
2. A prior plan is the attachment or comment with that name or title. Replace
   it once the new one is in place.
3. Add or update a single `Plan: <link>` line in the issue description. Leave
   the rest of the description unchanged.

## Local Markdown

The plan file is the published plan. Save it as `plan-<short name>.md` by the
local-files rule in [issue-tracker.md](issue-tracker.md). A file of that name
from a prior run is the prior plan: update it in place. If the issue is itself
a local file, add or update a single `Plan: <path>` line in it.
