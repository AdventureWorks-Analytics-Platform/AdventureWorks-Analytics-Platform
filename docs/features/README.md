# Feature documentation rule

Approved by the project owner on 2026-12-23. It applies to every role.

## Shared names

| Name | Meaning |
|---|---|
| Bé | The project owner: gives the work and approves it |
| EMA | Claude in the main chat: splits the work and reports to Bé |
| Agent | Claude working in one thread, called by its role: Agent PO, BA, Dev, QC or Reviewer. QC is the role shown as Test on the Board |
| Board | The Delivery Board page, which shows every Task and its status |
| Status | To do, Working, Blocked, Review, Failed, Done |
| Go / Hold / Ship | Bé's commands: continue / stop / approved for the real version |

Work is split in this order:

Project > Release > Feature > Phase (only if needed) > Task > Checklist > IC

| Level | Meaning | Example |
|---|---|---|
| Release | Features done in the same round: R1, R2... | R4 |
| Feature | One new value for the product, approved by Bé before work starts | Revenue forecast |
| Phase | A part of a large Feature | Phase 1: data |
| Task | One piece of work with its own result | Test with real data |
| Checklist | The list of checks of one Task | |
| IC (Item Criteria) | One line of a Checklist | Total revenue matches |

Each Feature comes with a Spec, an Impact list, TCs (test cases) and a Release note. A Bug is a fault found while testing; it is always linked to the TC that failed.

A criterion (C1, C2...) in the Spec says when the Feature is done. A TC proves one criterion. An IC only tracks a step inside a Task.

## Two documents per Feature

Every new Feature has two separate documents.

| Document | Reader | File | Template |
|---|---|---|---|
| Agent document: Spec, Impact list, TC, Release note | Agents | `docs/features/<slug>.md` | `_TEMPLATE.md` |
| Overview page | Bé | `docs/features/<slug>-overview.md`, or a shared page with the same sections | `_OVERVIEW_TEMPLATE.md` |

The approved example of an overview page is `project-overview.md`.

## Order of work

1. BA writes the Spec, Dev writes the Impact list, and BA writes the overview page with the expected results. They report to the PO.
2. Bé reads the overview page, adjusts it and approves it. No code before that approval.
3. QC writes the TCs from the Spec and the Impact list, before Dev writes code.
4. Dev writes the code. QC runs the TCs and fills in Actual and Result. A failed TC gets a Bug; Dev fixes it and QC runs that TC again.
5. Reviewer checks the change when the Feature needs a review.
6. Dev and QC write the Release note and correct the Impact list.
7. When all Features of the Release, or the Project, are done, BA replaces the expected results on the overview page with the real ones. Bé reads it one last time.

During steps 3 to 6, do not send Bé the agent document to read. Ask only when something changes a lot from the approved page.

A small bug fix needs only the header, one TC that shows the bug and the Release note, and no overview page.

## Rules for the agent document

- One file per Feature, fixed headings, facts only, at most about 120 lines.
- Another agent must be able to continue the work from this file alone.
- Test results are written once, in the TC table. The Release note gives only the count and the ids that did not pass.
- Automated tests (pytest, dbt) stay in the code. A TC may name one as its step instead of repeating it.

## Rules for the overview page

- Vietnamese, business words, short sentences. Explain any technical term right beside it.
- Keep the sections and their order: overview and current stage, key points, workflow with one diagram, before and after release, what is affected, test results, value.
- Take every number from the repo or a real run, never from a guess. Say plainly what was not measured or only partly reached.
