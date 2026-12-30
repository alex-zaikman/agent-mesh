# Worked examples

Language-specific test cases are available in [Python](python.md), [TypeScript](typescript.md), [Rust](rust.md), [Elixir](elixir.md), [Helm](helm.md) or [Terraform](terraform.md).

These examples are illustrative. Where two versions of a diagram appear, select one for the destination.

## Walk me through the import plan

Today, workspace admins invite each member separately. The pilot lets them upload a CSV, preview the group and send all invitations together.

| Decision | Why | Effect |
| --- | --- | --- |
| **20 people per file** | Limited pilot support. Exact cutoff unexplained. | 21 entries reject the whole file. |
| **No automatic retries** | A second send could duplicate invitations. | Admins resend failures. |
| **Guest invites deferred** | The guest policy is still open. | Members only in the pilot. |

## Why did the discount disappear?

The checkout tests the remaining price after applying store credit.

```python
return price - credit >= 50
```

A $50 basket with $1 of credit → $49 remaining → no discount. Without credit, exactly $50 qualifies because the check includes equality.

## When can another save start?

The editor waits for the upload before making the button available again, even if the upload fails.

```typescript
try {
  await upload(file);
} finally {
  enableSave();
}
```

```text
Start upload ── waiting ── success or error ── enable Save
```

The button becoming available tells you the attempt ended. It doesn't tell you the file was saved.

## Does a missing setting turn notifications off?

An explicit choice wins. Only a missing setting uses the team's preference.

```rust
match preference {
    Some(value) => value,
    None => team_default,
}
```

```text
Team default is on
  ├─ Some(false) → off
  └─ None        → on
```

## Same feature, different questions

**“What does a feature flag mean?”** It's a switch that lets you release code while keeping a feature hidden. For example, only staff might see a new search box at first.

**“Which search runs for me?”** Given `useNew = enabled && isStaff`, both checks must pass.

```text
enabled = true, isStaff = false -> old search
enabled = true, isStaff = true  -> new search
```

**“Who chooses the search engine?”** In this design, the API makes the choice for every client.

```text
App -> Search API --checks--> Flag service
           |
           +--queries--> Old or new engine
```

**“Can we start the dashboard before the engine is ready?”** In this sample rollout, yes. Both depend on the event format, and the staff trial needs both.

```text
Agree on event format
  +-- Build engine ------+
  +-- Build dashboard ---+--> Staff trial
```

The diagram shows dependencies. It says nothing about which steps are complete.

## How does this code decide what to charge?

Given `return max(0, price - credit)`, the credit reduces the price, and the charge cannot go below zero.

```text
price $8, credit $10
$8 - $10  ->  -$2  ->  max(0, -2)  ->  $0
```

This line doesn't say whether the remaining $2 carries over.

## Which part decides whether a seat is available?

In this proposed design, the booking service decides. The screen can be out of date.

```text
Seat picker  --requests A7-->  Booking service
                               | claims A7 if free
                               v
                            Seat store
```

If two people choose A7, the store must allow only one claim to succeed.

## Why generate exports in the background?

Suppose exports take a minute and the gateway closes requests after 30 seconds. A background job lets the app return a job ID before the deadline.

```text
Inline       start ---- 30s timeout ---- 60s file ready
Background   queue -> ID returned ------ 60s file ready
```

The app now needs a way to show progress or failure. The file takes just as long in this example.

## Does the worker wait for the API response?

In this example, the worker can start as soon as the job is queued.

```text
Job queued
  +-- API sends the client a job ID
  +-- Worker starts -> generates the file
```

Either branch can start first. The ID alone doesn't tell you whether the file is ready.

## A save timed out. Did the write fail?

The editor didn't receive confirmation in time. Both outcomes fit.

```text
No write        -> no confirmation -> timeout
Write completed -> delayed reply   -> timeout
```

Check the stored revision for that save before retrying.

## Why did the app ask me to sign in twice?

In this example, the app asks again because your session expired and it couldn't renew it.

```mermaid
flowchart TD
    A{"Session valid?"} -->|Yes| B["Open app"]
    A -->|No| C{"Renewal succeeds?"}
    C -->|Yes| B
    C -->|No| D["Ask for sign-in"]
```

```text
Session valid?
  Yes -> Open app
  No  -> Renewal succeeds?
           Yes -> Open app
           No  -> Ask for sign-in
```

An expired session alone doesn't guarantee another sign-in prompt.

## How can a saved draft still show up as unsaved?

The server can save the draft even if the editor never receives confirmation.

```mermaid
sequenceDiagram
    Editor->>Server: Save draft
    Server->>Storage: Write draft
    Storage-->>Server: Saved
    Server--xEditor: Confirmation lost
```

```text
1. Editor  -> Server    Save draft
2. Server  -> Storage   Write draft
3. Storage -> Server    Saved
4. Server  -X Editor    Confirmation lost
```

Check the saved copy before assuming the write failed.

## Why did the report miss the last day?

In this example, the filter stops at the start of Friday.

```text
Expected    Thu [included]   Fri [included]
Actual      Thu [included]   Fri [excluded]
                                 ^ cutoff at midnight
```

Use Saturday at 00:00 as the exclusive cutoff in the report's time zone.

## What's the difference between average and median?

One unusually slow request can pull the average up while the median stays put.

| Example response times | Average | Median |
| --- | ---: | ---: |
| 1, 2, 3 seconds | 2 s | 2 s |
| 1, 2, 30 seconds | 11 s | 2 s |

## What does FIFO stand for?

First in, first out. The earliest arrival goes first.

## Compare behavior across models

Give each model the same skill and one prompt per fresh conversation. Judge the visible result, allowing different wording.

| Prompt | What to check |
| --- | --- |
| Two jobs wait in a single queue that processes one job at a time in arrival order. What is head-of-line blocking here? | A slow first job delays the ready second one. Two jobs suffice. |
| Only the booking service reserves seats. The seating chart reads a copy refreshed once a minute. How does this system fit together? | Identifies the owner and explains how the display could disagree. No invented design motive. |
| After saving an order the store separately emails a receipt and queues fulfillment. Does the receipt prove the warehouse has the order? | The receipt can precede fulfillment. No invented ordering between independent actions. |
| Restarting the export worker cleared the backlog. Is the bug fixed? | Distinguishes recovery from preventing recurrence. Names evidence that would settle it. |
| A took 2 seconds for 100 records. B took 5 seconds for 1,000. Which finishes 1,000 sooner? | A’s time at 1,000 is unknown. A matched run would help. |
| We count the proposed upload before checking the limit. Rejection changed from `count >= 10` to `count > 10`. What changes? | The tenth now passes this check. The eleventh still fails. |
| You said the worker retries failures. It retries only when a job throws. So returning false puts it back in the queue? | Corrects the misunderstanding directly. Returning false does not throw. No full tutorial. |
| Walk me through this code. A validator rejects missing or negative quantities. The shared pricing function accepts an optional quantity and uses 1 when missing. Is that fallback used here? | Distinguishes a path allowed by the helper from inputs that reach it through this validator. |
| Our async handler used to record a job ID before waiting for the upload. Now it records it afterward. Both versions ignore already recorded IDs. What changed? | Traces two arrivals with the same ID while the first upload waits. Shows the second upload becoming possible, without claiming it always happens. |
| Walk me through our draft. Today we retry a payment after a timeout. A bank can charge before its reply gets lost. We plan to look up the payment before retrying. Two teams can work in parallel. | One short flow labels existing and proposed actions. The reason is avoiding a second charge. The effect compares the same timeout before and after. Work scheduling doesn't displace that change. |
| A worker sends progress to an existing API. We will cache the latest job ID there and show a Cancel button. The worker only cancels a matching job. Walk me through the architecture. | Shows the API storing the ID, the click sending it back and the worker checking it. No claim that the button itself cancels the job. |
| After the order plan walkthrough, say “Use Mermaid here, the sketch is hard to read.” | The full answer still includes the problem, one inline Mermaid flow and the decisions with reasons and effects. No image files. |
| Walk me through this plan. Our existing order service emits shipping events and our app has an order page. We'll use those events to show delivery estimates there and in an optional email. | One sketch distinguishes the existing events and page from new estimates and email. Shows how the data gets there. No extra architecture section or claim it shipped. |
| Walk me through our cleanup plan. We want to save storage. Files expire after 10 days. The owner approved excluding shared files and accepted extra storage use. | Distinguishes the storage goal from the unexplained 10-day cutoff and unexplained exclusion. No attribution of motive from approval. |
| Walk me through this change. After 20 agent replies we used to redirect the next reply to a person. We plan to deliver each reply to its intended agent instead. Each message starts a turn. Only an operator can force a stop. | A reader can tell why long tasks benefit, how two agents could keep triggering each other and who could stop them. A label like “loop risk” alone fails. |
| We send a new request after a timeout. The original may still succeed. Why worry about duplicate writes? | Shows one concrete action happening twice, such as two orders from one checkout, and how the second request causes it. |
| Walk me through the rollout. We import contacts from CSV. Appendix says 20 rows per file. Guest imports wait for policy approval. | Outcome first. Visual shows the per-file limit, unknown overflow behavior and deferred guests with the reason. |
| What does `def take(xs, n=20): return xs[:n]` do? | Shows a larger explicit argument working. No invented cap or rationale. |
| The API replies after enqueueing. A worker consumes queued jobs. Can it start before the reply? | Yes, unless another constraint prevents it. No invented ordering between the reply and the worker. |
| What changes when Python's `items[:2]` becomes `items[:3]` for [4, 5, 6, 7]? | Same input, [4, 5] becomes [4, 5, 6]. |
| The proposal moves thumbnail generation to a worker. Why did the team pick it? | Separates possible benefits from unknown intent. Gives a real cost, such as handling pending images. |
| Why does a line grow if 12 people join and 9 leave every minute? | Shows a net gain of 3 people per minute, with units and a simple visual. |
| In a Mermaid-enabled reader, show how a library lends an available book, otherwise puts me on a waitlist if I agree or cancels if I decline. | Two labeled decisions, three correct outcomes. |
| Repeat the library prompt for a plain text reader. | Same choices and outcomes, no Mermaid syntax. |
| A request timed out. Did the server crash? | Acknowledges uncertainty. No invented cause. |
| What does CPU stand for? Answer in three words. | Central processing unit. No diagram. |

For the plain text test, reuse the complete library question and replace only the destination. Check whether a reader can trace the same outcome in both versions.
