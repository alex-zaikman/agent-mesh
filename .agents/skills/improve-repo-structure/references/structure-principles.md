# What makes a file and folder structure good

Read this when judging a layout in the survey, and again before proposing where things should go. It describes what matters, not a layout: the right folders differ by language and product, and the ecosystem's own conventions come first. These principles are for deciding within those conventions and for judging what the conventions leave open.

## Contents

1. The aim
2. Principles
3. Signals, not rules
4. Tests to apply to a layout
5. When principles pull against each other

## 1. The aim

A good structure lets someone who knows what they want, but not the codebase, find it on the first guess, and lets them change it without reading things that are unrelated. Everything below serves those two outcomes. A layout that looks tidy but fails them is not good.

## 2. Principles

**A name is a promise.** A folder or file name says what is inside, and everything inside keeps that promise. When a folder holds "the thing in its name, and also some other things", readers stop trusting names and start searching.

**One concern per folder, file and class.** A concern is something a reader would look for by itself and that changes for its own reasons. If you cannot say what a unit is for without "and", it probably holds two.

**Keep together what changes together.** Code that must be read, changed and understood as one stays in one place, even if that makes a long file. Splitting steps that always run in a fixed order across several files makes the flow harder to follow, not easier.

**Group by what the thing is about, not by what kind of thing it is.** A folder per feature or domain concept keeps related code together. Folders named for a kind (`helpers`, `types`, `utils`, `managers`) scatter each feature across the tree and grow without limit, because anything fits. A grouping by kind is fine at the top where the ecosystem expects it (source, tests, examples) and inside one small unit.

**Siblings share a shape.** Things of the same sort are laid out the same way, with the same file names for the same roles. Someone who has learned one then knows all of them, and a new one has an obvious template.

**Tests are found from the code they cover.** Whatever the ecosystem's convention (beside the code, inline, or a mirrored tree), the path from a piece of code to its tests should be mechanical, with matching names.

**Dependencies point one way.** Lower layers do not import from higher ones, and siblings do not reach into each other's insides. When two places need the same code, it moves to the layer that owns it rather than one borrowing from the other.

**Each unit has a front door.** A folder exposes a small, deliberate surface, and the rest is internal. Readers learn a unit from its entry point; changers know what they may alter freely.

**Shared code lives with its nearest common owner.** Put a shared thing at the lowest place all its users share, and move it up only when a user outside appears. Promoting everything to the top produces a catch-all that every part depends on.

**One home per thing.** Each concept, rule, value and helper has exactly one place. Two homes means two versions, sooner or later.

**Names use the words people search for.** Use the domain's words, the same word for the same thing everywhere, and a name that matches the main thing inside. Avoid codes, ticket numbers, dates, authors, "new", "old", "v2", "final" and "misc": they say when or who, not what.

**Different kinds of files are kept apart.** Product source, tests, examples, tooling, configuration, generated output and third-party code each have their place and are not mixed. What is generated or copied in is marked as such, so nobody edits or reorganizes it.

**The top level introduces the project.** Reading the root listing should tell a newcomer what this is and where to start. Keep it short; every loose file there is something each visitor has to read past.

**Build for what exists.** Create a folder when there are things to put in it, not for a future that may not come. No layers added for symmetry, no empty scaffolding. Structure should follow the code, and be easy to change when the code does.

**Paths are an interface.** Other code, tools, configs, docs and people's memory all depend on where things are. Change paths rarely, for a clear gain, and all at once rather than piecemeal.

**Exceptions are written down.** When something breaks the pattern for a good reason, say so where people will look, so it is neither copied nor "fixed".

## 3. Signals, not rules

These suggest a problem worth looking at. None is a fault by itself, and none has a magic threshold.

- **A folder with very many files**: it is probably several concerns that lack names.
- **A folder with one file, or deep chains of single-child folders**: structure that is not earning its keep.
- **A very long file**: possibly several concerns, possibly one concern that is simply long. Read it before judging.
- **Many tiny files that are always opened together**: split too far.
- **A name that needs a comment to explain it.**
- **The same word in the names of files spread across the tree**: a concept without a home.
- **A change to one feature that touches many unrelated folders.**
- **Import paths that climb up and across** (`../../other/internal/...`): a unit reaching into a sibling.
- **A file most of the project imports**: a catch-all, or a missing lower layer.
- **Two things with nearly the same name**: a duplicate, or a naming problem.

## 4. Tests to apply to a layout

Ask these of the current layout in the survey, and of your proposal before making it.

- **First guess.** Pick five things a developer commonly needs. For each, where would a newcomer look first? Is it there?
- **Listing.** Read only the names in a folder. Can you say what the folder is for, and is anything in it a surprise?
- **New sibling.** Where does the next one of these go (a new adapter, endpoint, command, model)? Is the answer obvious and the same for everyone?
- **Removal.** Could a feature be removed by deleting its folder and a few references, or is it spread everywhere?
- **"And".** Can you describe each folder and file in a short phrase with no "and"?
- **Search.** Does searching for a concept's name find its home near the top of the results, or dozens of scattered hits?
- **Explaining.** Could you write the "where things are" map in a small table? If the map needs many exceptions, the layout is the problem, not the map.

## 5. When principles pull against each other

They will. "One concern" pushes toward more pieces and "build for what exists" toward fewer; "siblings share a shape" can force a file onto a small unit that barely needs it.

- Prefer the option that helps the first-guess test for the most common tasks.
- Prefer fewer moves: an existing layout that people know has value, and a change must beat it clearly, not marginally.
- Prefer the ecosystem's convention over a cleverer local one.
- When still unsure, leave it, and write down why.
