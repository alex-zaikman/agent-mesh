# Elixir · Same default, different invalid inputs

Check the actual map keys, function clauses and guards. Distinguish what reaches a helper from what an HTTP endpoint accepts after validation.

**Example. Why do two list endpoints disagree?**

Both helpers default to 20 and cap the result at 100. This table passes the value directly under each helper's expected atom key.

| Input | Page size | Cursor limit |
| --- | ---: | ---: |
| Key absent | 20 | 20 |
| Integer 0 | 1 | 20 |
| String "30" | 1 | 20 |
| Integer 30 | 30 | 30 |
| Integer 120 | 100 | 100 |

The map lookup uses the default for a missing key. When the key exists but fails the positive integer check, the helpers choose different fallback values.

Transfer check — Does the caller turn a string into an integer before either helper runs?
