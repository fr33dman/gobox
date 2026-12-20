# Coding style

Write code for human developers who will maintain it without access to the agent or its conversation history. Optimize for correctness, clarity, simplicity, and maintainability.

## Engineering principles

- Follow the [Uber Go Style Guide](https://github.com/uber-go/guide/blob/master/style.md), [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments), and [Effective Go](https://go.dev/doc/effective_go).
- Follow the principles described in *Clean Code* by Robert C. Martin and *A Philosophy of Software Design* by John Ousterhout, adapted to idiomatic Go.
- Apply KISS, YAGNI, DRY, SOLID, separation of concerns, and information hiding pragmatically.
- Prefer the simplest solution that satisfies the requirements. Design for known requirements, not hypothetical ones.
- When principles conflict, prefer clarity and simplicity over mechanical adherence to a principle or pattern.

## Readability and design

- Keep entry points thin. Show the main steps first and put details in the functions, scripts or linked pages that own them.
- After imports, group package declarations in order with one block each for types, constants and variables, followed by functions and methods. Omit unused blocks.
- Keep functions focused on a single responsibility and at a consistent level of abstraction.
- Extract functions and modules when they hide meaningful complexity, not merely to reduce line count.
- Minimize the number of files, functions, and types a reader must inspect to understand an operation.
- Keep related behavior together. Make dependencies, side effects, state ownership, and resource lifecycle explicit.
- Introduce interfaces, abstractions, and design patterns only when they solve a concrete problem.
- Prefer straightforward, idiomatic Go over clever or unnecessarily generic solutions.
- Name code for what it does, not its implementation or history. Use consistent domain terminology.
- Wrap errors with meaningful context.

## Comments and documentation

- Write comments and documentation in English.
- Document exported symbols with idiomatic Go doc comments.
- Comments must be concise and substantive. Explain behavior, constraints, invariants, or rationale, not the history of the edit.
- Separate distinct logical blocks with blank lines. Comment non-obvious blocks where additional context helps the reader.
- Preserve comments that explain non-obvious behavior.
- Do not use em dashes, en dashes, or spaced double hyphens as punctuation in code, comments, strings, or documentation.
- Ensure files end with a newline.

## Change discipline

- Use language-server navigation when available.
- Follow existing project conventions and architectural boundaries.
- Avoid unrelated edits, speculative refactoring, and unnecessary dependencies.
- Preserve existing behavior and public contracts unless the task requires changing them.
- Review changes from the perspective of a developer unfamiliar with the implementation.
- Simplify unnecessary complexity before delivery. Do not trade readability for better lint metrics.
- Format changed files and run relevant tests and static analysis. Report any checks that could not be completed.
