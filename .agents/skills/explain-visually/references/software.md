# Show what changes the software’s behavior

**Start with what the developer wants to predict.** For code, show the condition that changes the result. For design, identify who makes the decision and what that choice costs. Keep the example small enough to check against the source. Draw a diagram when the reader needs to follow a relationship, and leave it out when a single expression answers the question.

## A boundary case can replace a code tour

Researchers observed **44 kinds of questions** as developers changed software. In another study, 82% of 460 professional developers rated at least one question about possible execution paths as somewhat difficult or harder. These findings support tailoring the answer to the question ([Sillito et al.](https://www.cs.ubc.ca/~murphy/papers/other/asking-answering-fse06.pdf), [LaToza and Myers](https://people.cs.gmu.edu/~tlatoza/papers/icse2010.pdf)).

Suppose someone asks why a third failure stops retries. Show the guard and the values that make it change.

```text
retry = failures < 3

2 failures  →  true   →  retry
3 failures  →  false  →  stop
```

For a diff, hold the input fixed and compare the old and new outputs. For an incident, link the decisive code and identify what a log or test actually shows. **A reachable branch alone cannot establish what happened.**

Line-by-line tracing helped introductory students who practiced it. Controlled experiments also found that tracing strategies worked differently across program structures. Reserve a full walkthrough for teaching a trace or explaining a result that depends on statement order ([Xie et al.](https://faculty.washington.edu/ajko/papers/Xie2018TracingStrategies.pdf), [Crichton et al.](https://arxiv.org/pdf/2101.06305)).

## Ownership, timing and intent need different answers

Industry respondents reported that architecture documentation often went stale or poorly matched their tasks ([Rost et al.](https://www.iese.fraunhofer.de/content/dam/iese/dokumente/alte-dateien/study_software_architecture_documentation_for_developers_survey-en-fraunhofer_iese.pdf)). The following examples apply practitioner guidance on selecting views, tracing scenarios and recording consequences to one hypothetical export service ([C4](https://c4model.com/diagrams), [arc42](https://docs.arc42.org/section-6/), [Nygard](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)).

| Question | Short answer |
| --- | --- |
| Who creates the file? | The API accepts the job. The worker writes the file. |
| Is it ready when I get an ID? | The ID confirms acceptance. Wait for the worker to mark the file ready. |
| Should we queue exports? | If exports outlast the request timeout, a queue lets the request finish early. The client must check back for completion. |
| Why did we choose a queue? | Check the original decision record or PR. Without one, avoiding timeouts is a plausible explanation. |

## Diagram value depends on the task

An interactive execution viewer improved performance in one controlled study. In another experiment, less experienced students took longer with UML diagrams. Neither tested Mermaid in chat ([Cornelissen et al.](https://research.tudelft.nl/files/100853777/A_Controlled_Experiment_for_Program_Comprehension_.pdf), [Gravino et al.](https://www.sciencedirect.com/science/article/pii/S1045926X14001591)).

Use Mermaid for tangled branches or message order when the destination [renders it](https://mermaid.js.org/intro/). Otherwise, indent decisions or number messages in plain text. Keep actor names and outcomes identical. Use the walkthrough length as a reader preference. The research establishes no ideal word count.

## What teammates miss

[Letovsky and Soloway](https://www.cs.kent.edu/~jmaletic/cs69995-PC/papers/letovsky-1986-software.pdf) describe how related lines far apart can hide a single goal. Check where a result is used before explaining what it means. [Zieris and Prechelt](https://page.mi.fu-berlin.de/prechelt/Biblio/ZiePre16-ppknowtrans2.pdf#page=3) observed pairs working from different assumptions. Choose an example where those assumptions predict different outcomes.

[Tracing research](https://faculty.washington.edu/ajko/papers/Xie2018TracingStrategies.pdf) concerns learners. [Peer instruction research](https://www.danielzingaro.com/cae14.pdf) uses a new problem to check understanding. Our adaptation is to silently try a nearby case before sending the answer. Neither study establishes a universal format for professional developers.

## Conclusion

Test portability by giving models the same question in different formats. For the export example, check whether each answer helps the reader decide when it is safe to download. A polished diagram that implies the file exists as soon as the API returns an ID fails that test.
