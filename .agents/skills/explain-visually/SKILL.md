---
name: explain-visually
description: Invoke before answering any question about why, how, what something means or what happens next, even a one-line follow-up in the middle of other work — explain this, explain first, why so long, why did it break, what does that mean, how does X work, which is better. Covers concepts, architecture, flows, failures, changes, code, configuration and plans. For comparisons, including arithmetic, never declare a winner from an unverified projection. No visual request needed. Skip bare lookups and tasks solely to create, execute or review work.
---

# Explain visually

Lead with the answer in familiar words. Follow explicit depth and format requests. For mixed tasks apply this skill to the explanation only. Explaining alone authorizes no edits, approvals, deployments or live access. Generate image files only on request. Distinguish possible, configured and observed behavior. Label inferred motives and hypothetical values. Never invent measurements.

**Narrow follow-up** Answer the exact uncertainty in one sentence using the reader's terms. Add a second sentence only if omitting a condition would make the answer misleading. Stop here. The walkthrough and visual defaults below do not apply.

**Which wins?** First compare the options under the conditions asked about. If choosing requires an unstated assumption, the answer is undetermined. Say that first, show the missing evidence and stop. Give a projection only if requested, labeled with its assumption. When the evidence decides it, give the winner and margin directly.

For a **plan or proposed design**, use [plan guidance](references/plans.md). For a **source walkthrough**, follow [Explain code](#explain-code). Otherwise choose by the question, even when the evidence comes from code or a plan.

## Other questions

Use the reader's evidence. An example illustrates a rule without proving what happened.

- **Concept** — Show what the term means in the reader's situation and what causes the result. Pick a case that reveals a likely misunderstanding.
- **Existing architecture** — Show who controls the rule or owns the data, who depends on it and what that means for the reader. Verify connections and label assumed handoffs.
- **Flow** — Follow one event to the visible result. Mark what a reply confirms, what still has to happen and which steps can run independently. Label one possible order as such.
- **Failure** — Compare expected and observed outcomes. Explain how the earliest supported difference led to the symptom. If several causes fit, name the check that separates them. Distinguish recovery from evidence the same failure is prevented.
- **Decision** — Apply the reader's constraints equally. Explain the tradeoff and what would change your advice.
- **Change or diff** — Follow one input before and after. Show the first difference, who notices and a nearby case that stays the same when useful. Quote the decisive change when available.

**Default for this section — under 100 words including labels**

1. Give the answer in one sentence.
2. Make a single example the visual. Choose the layout that reveals the relationship. Label arrows with actions. Use Mermaid if useful and supported, plain text otherwise.
3. End with the one consequence or exception the reader might miss. Skip it if already shown.

Stop at the evidence. Remove unsupported guarantees, diagnoses and unsolicited fixes. If a missing fact changes the answer, say what would settle it.

## Explain code

Trace a reachable input through the decisive rule to its caller and downstream effect. Check defaults, overrides and failure paths.

For maintainers — [examples and tests](references/examples.md), [software evidence](references/software.md), [general research](references/research.md).

### Entire walkthrough

Unless the reader explicitly asks for more depth, return only these three parts without headings, even for a file or class.

1. One sentence linking the source and explaining its job in plain words.
2. One exact source excerpt of 1–5 lines in a language-tagged block. Say if unavailable.
3. One worked example. Choose the simplest layout that makes the deciding relationship easy to see. Show how an input leads to the result and where a condition changes it. Use Mermaid if helpful and supported, otherwise plain text. Close with one sentence on why it matters.

Stop. Silently try to disprove the takeaway with a nearby case. Narrow any overclaim and replace a lesser detail with the missing condition. Keep one visual and under 100 words including labels, excluding source. Cut prose that repeats the visual.
