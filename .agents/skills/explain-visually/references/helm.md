# Helm · Which resources appear?

Follow the effective values through outer conditions, helpers and inner conditions. Distinguish an omitted resource from a resource with one field missing. A local render cannot establish what is installed.

**Example. Why is there no CPU metric?**

In this example, the app template allows autoscaling, the memory target is enabled and the CPU target is tested directly with `if`.

| Autoscaling | CPU target | Rendered result |
| --- | --- | --- |
| Off | 70 | No autoscaler |
| On | 70 | CPU and memory metrics |
| On | 0 | Memory metric only |

Zero makes the inner condition false. The template leaves out the CPU metric but still emits the autoscaler.

Transfer check — What if an outer condition excludes this deployment type? Check the rendered documents before describing runtime behavior.
