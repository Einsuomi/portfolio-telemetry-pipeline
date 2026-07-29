# Pipeline source

The pipeline's `root_path` points at this folder. Only `transformations/` is inside the
`libraries` glob, so only its files are evaluated when the pipeline runs.

- `transformations/` — bronze, silver and gold dataset definitions. One dataset per file.
  **Only `.py` and `.sql` files may live here.** The glob does not skip anything it
  matches, so a stray `.gitkeep` or `.md` fails the whole update with
  `UNSUPPORTED_LIBRARY_FILE_TYPE` (learned the hard way, 2026-07-29).
- `utilities/` — importable modules, not evaluated. Importable because the pipeline's
  `root_path` is this folder. Home of the explicit bronze schemas that mirror §3 of the
  source contract, and of the shared Auto Loader reader.
- `explorations/` — ad-hoc notebooks, run outside the pipeline lifecycle. Outside
  `root_path`'s import scope too, so they cannot `import utilities` — anything they need
  from it gets copied in, with a note saying so.

The two extract scripts live one level up in `src/`, deliberately outside this folder:
they are job tasks that run *before* the pipeline, and anything under the glob would be
evaluated as pipeline source.

Commit notebooks in Databricks source format (`.py`) — see rule 2 in `CLAUDE.md`.
