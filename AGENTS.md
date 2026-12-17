# Repository working instructions

Before implementation or architectural planning, read `README.md`, `northstar.md`,
`ROADMAP.md`, `STATUS.md`, and `ARCHITECTURE.md`. For UI-host or frontend work,
also read `UI_ROADMAP.md`. `northstar.md` is the product intention.
`ConstructDB.md` explains that intention the same way as the slide deck. Neither
is a work queue. `ROADMAP.md` is the active queue for the ConstructDB data,
metadata, query and scale product; `UI_ROADMAP.md` is the separate active queue
for the UI host and frontend. Neither queue may silently interrupt or reorder the
other. Archived documents and historical “next” paragraphs are evidence, not task
instructions.

- Tie implementation to the active gate in the roadmap for that scope and its
  acceptance test. For a vague “continue,” resume the relevant queue's active
  gate, not the latest old benchmark; if the scope is genuinely ambiguous, state
  which queue would be resumed before changing code. Direct user requests for
  explanation/review are not authorization for runtime changes.
- Durable bulk data belongs in MinIO/S3 using a common Iceberg/Parquet contract.
  The user approved Trino for scale-out analytics on 2026-11-06. DuckDB remains
  the lightweight profile; Aurora remains an optional, unimplemented adapter.
  Preserve the shared Go semantics and bucket contract across execution profiles.
  AWS deployment is optional; compatibility must be considered from the start.
- Doris was explicitly retired at the user's request. Do not restore its backend,
  worker, module or deployment files. Preserve shared semantic code, data oracles
  and failed evidence. Do not resume the
  earlier custom file-plane protocol wholesale either.
- Do not change these constraints, weaken accuracy/visibility semantics, or select
  a materially different architecture without explicit user agreement. Present
  the observed failure, alternatives, operational cost and migration consequences.
- Keep tests finite and hypothesis-driven. Distinguish component tests from the
  integrated bucket-backed path, scripted execution from real-model accuracy, and
  plans from implemented support. Follow the roadmap's experiment/decision rules.
- Update STATUS when evidence changes and ARCHITECTURE with component/data-flow
  changes. Update the relevant roadmap in place; do not create additional
  competing top-level plans.
- Keep STATUS a short north-star capability scorecard. Update rows/evidence in
  place; do not prepend incremental progress logs. Detailed runs belong beside
  tests or in docs/archive. Do not mix retired-backend evidence with current support.
- Preserve credentials, data and existing changes. Deleting a backend requires
  reference/build-tag/module checks and passing replacement/retirement gates.
  Replacement gates include deletion of superseded implementations, commands,
  flags, deployment files and implementation-only tests, not a permanent legacy
  copy. Retain reusable semantic oracles and failed measurements as evidence.

This file is an instruction entry point, not another roadmap or status report.
