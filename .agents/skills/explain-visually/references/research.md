# What to borrow from good explanations

- [CDC Clear Communication Index](https://www.cdc.gov/ccindex/tool/page-2.html) puts the main message first. Answer the question before giving background.
- [Mayer and Fiorella on multimedia learning](https://doi.org/10.1017/CBO9781139547369.015) report experiments on removing irrelevant material, cueing important structure and placing labels near graphics. Delete decorative branches and label the point of change directly.
- [Institute of Education Sciences practice guide](https://ies.ed.gov/ncee/wwc/PracticeGuide/1) recommends pairing graphics with words and connecting abstract ideas to concrete examples. Follow one job through a queue before discussing throughput.
- [UK Office for National Statistics chart guide](https://service-manual.ons.gov.uk/data-visualisation/chart-types/choosing-a-chart-type) starts with the relationship the reader needs to see. A table can answer an exact lookup faster than a graph.
- [Red Blob Games on pathfinding](https://www.redblobgames.com/pathfinding/a-star/introduction.html) builds up a search one step at a time. Borrow the technique by keeping a scene fixed and changing one input so the reader can see its effect.

The screen and word targets reflect the reader's preference for brevity. The research does not establish an optimal chat length.

## How to decide what to show first

- [Segel and Heer on narrative visualization](https://vis.stanford.edu/papers/narrative.html) describe the balance between a guided story and reader exploration. In a short answer, guide the reader along one path first. In a deeper explanation, let the reader compare alternative paths afterward.
- [Nielsen on progressive disclosure](https://www.nngroup.com/articles/progressive-disclosure/) describes deferring less-used interface features. The chat adaptation is to lead with the useful result and defer optional mechanics. Conditions that reverse the result belong up front.
- [The Feynman technique](https://fs.blog/feynman-technique/) suggests explaining in simple language to expose gaps. Use it as an editing heuristic. For example, replace “a synchronization issue” with the specific missed update when the evidence identifies one.
- [Bisra and colleagues on self-explanation](https://eric.ed.gov/?id=EJ1186664) studied learners generating their own explanations. This is distinct from reading a model's answer. For tutoring, a useful optional exercise is to predict a result after one input changes. Avoid quizzing someone who asked for a quick answer.

## Match the explanation to the reader's question

- **Concepts and follow-ups.** [Canonical’s writing guide](https://documentation.ubuntu.com/style-guide/) separates explanation from instructions. [Conversation research across 12 languages](https://journals.plos.org/plosone/article?id=10.1371/journal.pone.0136100) found that specific requests for clarification tend to receive shorter replies. Reuse the reader’s terms and repair the missing step.
- **Architecture and flows.** [ISO 42010](https://www.iso.org/standard/74393.html) leaves the medium open. [RFC 3665](https://www.rfc-editor.org/rfc/rfc3665.html#section-3.9) uses text columns to show real protocol exchanges. Show ownership for structural questions and required order for execution questions. A [sampled trace](https://research.google/pubs/dapper-a-large-scale-distributed-systems-tracing-infrastructure/) shows one run.
- **Failures.** [GitHub’s 2018 incident](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/) illustrates why restoring a connection and restoring consistent service can be separate events. Show which outcome the evidence supports.
- **Decisions and diffs.** [SEI’s tradeoff analysis](https://www.sei.cmu.edu/library/the-architecture-tradeoff-analysis-method/) examines interacting qualities. [Research on understanding code changes](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/07/howdosoftwareengineersunderstandcodechanges_fse2012.pdf) highlights rationale. Explain the deciding constraint or the behavioral difference and distinguish documented reasons from inference.

These are adaptations for short answers. The size limits are reader preferences. Test the result on a new case, allowing any visual that makes the right prediction easy.

## Portability

Follow the [Agent Skills specification](https://agentskills.io/specification) for the portable entry point. Keep the core instructions usable when copied into a plain prompt. [Mermaid flowcharts](https://mermaid.js.org/syntax/flowchart.html) and [sequence diagrams](https://mermaid.js.org/syntax/sequenceDiagram) express decisions and time order. [Rendering](https://mermaid.js.org/intro/) depends on the destination. A model's ability to write the syntax says nothing about whether a reader will see a diagram.
