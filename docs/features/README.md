# Feature documentation rule

Approved by the project owner on 2026-12-23. Every new feature has two separate documents.

| Document | Reader | File | Template |
|---|---|---|---|
| Agent document: spec, impacted list, release note | Agents | `docs/features/<slug>.md` | `_TEMPLATE.md` |
| Overview page | Project owner | `docs/features/<slug>-overview.md`, or a shared page with the same sections | `_OVERVIEW_TEMPLATE.md` |

The approved example of an overview page is `project-overview.md`.

## Order of work

1. BA writes the spec, Dev writes the impacted list, and BA writes the overview page with the expected results.
2. The owner reads the overview page, adjusts it and approves it. No code before that approval.
3. Dev and Test do the work. Do not send the owner specs to read. Ask only when something changes a lot from the approved page.
4. Dev and Test write the release note and correct the impacted list.
5. When all features of the round, or the project, are done, BA replaces the expected results on the overview page with the real ones. The owner reads it one last time.

A small bug fix needs only the header and the release note of the agent document, and no overview page.

## Rules for the agent document

- One file per feature, fixed headings, facts only, at most about 120 lines.
- Another agent must be able to continue the work from this file alone.

## Rules for the overview page

- Vietnamese, business words, short sentences. Explain any technical term right beside it.
- Keep the sections and their order: overview and current stage, key points, workflow with one diagram, before and after release, what is affected, test results, value.
- Take every number from the repo or a real run, never from a guess. Say plainly what was not measured or only partly reached.
