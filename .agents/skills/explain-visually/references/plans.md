# Explain a plan or proposed design

- **Design** — Show who owns a rule or follow one request between components. Label arrows with verbs. Distinguish acceptance from completion. Branch independent events or label one possible order. For a design choice, identify the constraint and cost.
- **Plan** — Read the actual plan. Compare against its starting point unless asked about current deployment. Verify what already exists and what changes from the problem and implementation sections or relevant source. Flag uncertainty instead of guessing. Separate proposals, approvals and verified progress. For delivery questions, show dependencies and parallel work. List order alone establishes no dependency. For completion questions, use the stated acceptance check.

For a **complex plan or proposed design**, even when asked to “walk me through it”, deliver this single view and stop. Use 140–200 words total, including table cells, unless the reader requests a different depth.

1. **Big picture.** In two or three sentences, show who had a problem, what happened and what changes. Introduce components by their job. Put scope and status in the title if useful.
2. **How it works.** Pick the smallest visual that lets a reader predict the result. For architecture, follow one example through the component that makes the decision to the visible outcome. When something changes, label the reused and changed behavior directly in the visual. Use the source's status (existing, proposed or shipped). If there is no comparison, don't manufacture one.
3. **Decisions.** Use one table, **Decision | Why | Effect**, with the three or four choices most likely to surprise the reader. Include any specific choice they asked about. Keep risks in the relevant rows.

Keep the same word budget. Replace the generic sketch with the architecture flow, never stack both. Put the reason for the design in the opening or a row. End at the table. Leave out internal decision IDs, phase inventories and extra sections unless requested.

## Find the decisions before compressing

Look past the summary. Check exclusions, footnotes, rollout and acceptance criteria. Keep details that change who can use it, what fails, cost or safety. Preserve exceptions that would reverse the conclusion.

For a plan, compare proposed behavior with current examples, earlier decisions and directly related plans. Follow relevant references or look up the earlier rule by feature. When the same action now has a different outcome, reserve a row for the most consequential reversal. Show **before → proposed** under the same conditions. Cite the earlier source when verified. A draft doesn't change live behavior.

Rank decisions by what a user or operator could do, lose or misunderstand. Favor changed defaults, authority, data exposure, irreversible actions and failure behavior. Omit scheduling, staffing and PR order unless asked about delivery or a dependency actually prevents use.

- **Decision** — Bold the limit or exclusion. Give units and scope. Distinguish a default from a cap, a page from a total, and deferred from excluded. Link the decisive source when available.
- **Why** — What constraint, harm or goal makes this choice preferable to the alternative? Look for evidence in the problem, alternatives and failure cases. The previous behavior belongs in Effect. A restatement, approval or generic benefit doesn't explain a choice. Mark inferred motives explicitly. If the reason is missing, say so, including when only a policy's purpose is known and the exact cutoff is unexplained.
- **Effect** — What happens to a real person or request? Show what happens just past a limit. For an adjustable default, compare the same oversized input with a larger setting. For a risk, show what triggers it, how it could continue and what stops it if known.

## Visuals

When the reader asks to change the sketch in a plan explanation, replace only the sketch. Return the complete revised explanation with context and the Decision | Why | Effect table unless they explicitly want the diagram alone.

Use one inline Mermaid diagram for architecture when supported or requested. Choose a flowchart for dependencies or branches, a sequence for timing, and a small comparison for changes without a flow. Use short labels. Collapse steps only when the same owner handles them and the distinction doesn't change the outcome. If the reader must trace several scenarios, keep the central one and put exceptions in the table. For plain text, use arrows or numbered steps. Generate image files only on request.

## Final silent check

Check each arrow against the plan's target flow or the relevant implementation for existing behavior. Verify sender, receiver, action and direction, including the reply path. Keep alternative execution paths separate. Never infer a direct call from a shared responsibility. If a handoff is unclear, omit it or show only the verified logical relationship.

Read the visual alone. Can someone tell what already works, what changes if anything, and where the decision happens? For plans, hide the Effect column. Does each Why still explain a choice? Preserve consequential reversals and caveats over scheduling detail. Cut repetition before cutting reasons.
