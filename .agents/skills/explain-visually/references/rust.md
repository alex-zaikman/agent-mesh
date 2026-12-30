# Rust · A missing value can be a valid case

Trace the matching arm through the caller. Distinguish an absent input from an absent result. Explain ownership or borrowing only when it affects behavior.

**Example. Who owns a saved reading?**

A reader can identify a reading by device or by session.

| Device ID | Session ID | Match result |
| --- | --- | --- |
| Missing | Missing | `Some(Local)` |
| Present | Missing | `Some(Device)` |
| Missing | Present | `Some(Session)` |
| Present | Present | `None` |

The loader skips an ambiguous reading. No IDs is a valid local reading, while two IDs give conflicting owners.

Transfer check — If the caller replaces `None` with a default, would it still skip the reading?
