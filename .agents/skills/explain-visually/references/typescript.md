# TypeScript · What does the caller receive?

Check the return type and follow the actual return, throw or rejected promise. A static type doesn't validate external input. Explain who handles a partial result.

**Example. What happens when a page limit is reached?**

Two clients both stop after two pages in this example. The server reports more results after page two.

| Client contract | What the caller gets |
| --- | --- |
| All pages required | A rejected promise. No list is returned. |
| Partial results allowed | The items so far with `complete: false`. |

The second caller must decide whether those items are enough. A preview could show them with a warning. A complete inventory cannot.

Transfer check — What changes if page two signals the end? Check the order of the completion test and the page limit.
