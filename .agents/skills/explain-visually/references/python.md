# Python · A lookup that also changes state

Check whether a read changes the next result. For mutable state, keep the same object across calls. For async work, distinguish recording an attempt from finishing it.

**Example. Why was B processed twice?**

This cache remembers two IDs. Seeing an ID again makes it the most recently used.

| ID | Remembered, oldest first | Action |
| --- | --- | --- |
| A | A | Process |
| B | A, B | Process |
| A | B, A | Skip duplicate |
| C | A, C | Process and forget B |
| B | C, B | Process again |

The second A refreshed its place. B was forgotten first. A size limit alone gives no fixed time window.

Transfer check — If duplicates don't refresh their place, which ID does C replace?
