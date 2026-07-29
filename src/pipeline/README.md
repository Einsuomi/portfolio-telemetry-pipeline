# Pipeline source

The pipeline's `root_path` points at this folder. Only `transformations/` is inside the
`libraries` glob, so only its files are evaluated when the pipeline runs.

- `transformations/` — bronze, silver and gold dataset definitions. One dataset per file.
- `utilities/` — importable modules, not evaluated. Home of the explicit bronze schema
  that mirrors §3 of the source contract.
- `explorations/` — ad-hoc notebooks, run outside the pipeline lifecycle.

The two extract scripts live one level up in `src/`, deliberately outside this folder:
they are job tasks that run *before* the pipeline, and anything under the glob would be
evaluated as pipeline source.

Commit notebooks in Databricks source format (`.py`) — see rule 2 in `CLAUDE.md`.
