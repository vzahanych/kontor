---
name: kontor-docs
description: Finds and applies Kontor's design documents in docs/. Use before answering a question about Kontor's goals, principles, architecture, components, cryptography or open decisions, before proposing or making a design change, and when adding or editing a document in docs/.
---

# Kontor design documents

Kontor's design is recorded in `docs/` at the repository root, and those documents are the source of truth for what Kontor is and how it is built. Read the relevant section before answering a design question or changing the design. Read it again for each task, because the documents change between tasks.

## Finding the right section

Documents are named `NN-title.md` and numbered in reading order. `docs/00-goals-and-architecture.md` is the founding description, which holds the goals, the principles, the architecture, the components, the cryptography rules and the list of open decisions.

The documents of the sample product, such as the payment gateway, lie in `reference/docs/`. They describe a system that is built with Kontor and not the framework, so nothing about a product belongs in `docs/`.

List the documents, then the sections of the one you need, and read only those sections:

```bash
ls docs/
grep -n '^##' docs/00-goals-and-architecture.md
```

## Applying a document

- A statement in the documents is decided. If a request contradicts one, name the statement before acting on the request.
- An entry under "Open decisions" is undecided. Give a recommendation and ask; do not choose on your own.
- If the documents do not cover a question, say so. Do not present an assumption as Kontor's design.

## Changing a document

A design decision takes effect when it is written into the documents, so a change to the design includes the change to `docs/`.

- Change every place that states the fact: the section text, the tables such as "Components" and "What is generated", and the "Open decisions" list.
- Remove an entry from "Open decisions" when its decision is made, and add one when a change raises a new question.
- In the "Components" table two candidates joined by "or" mark an open decision. Name a single component once the choice is made.
- Keep a count in the text equal to the list it introduces, for example "seven goals" and "six principles".
- Match the existing prose. A paragraph opens with a general statement, each following sentence adds detail to the one before it, and the wording is literal, in British spelling.
- A new document takes the next number, for example `01-...`.
