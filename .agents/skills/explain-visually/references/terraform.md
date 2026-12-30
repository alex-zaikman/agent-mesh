# Terraform · One input can drive multiple resources

Follow input defaults through each resource's own `for_each` or `count`. Show instance keys when identity matters. Separate declared instances from operations on an existing deployment.

**Example. Does disabling DNS creation disable the redirect?**

The configuration filters DNS records by a flag. It builds the redirect rules from the entire input map.

| Input | New record declarations | Rulesets | Rules |
| --- | ---: | ---: | ---: |
| Empty map | 0 | 0 | 0 |
| One redirect, default settings | 1 | 1 | 1 |
| Same redirect, DNS creation off | 0 | 1 | 1 |

The rule remains configured. Whether traffic reaches it depends on DNS outside this example. A configuration alone cannot establish what an apply would change.

Transfer check — For two redirects sharing one ruleset, only one requests a record. How many instances and rules are declared?
