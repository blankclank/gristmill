---
"gristmill": minor
---

One package with five subpath exports, replacing `@gristmill/{core,parsers,sources,coerce,fixtures}`.
Import `gristmill` for the pipeline and `gristmill/parsers`, `gristmill/sources`, `gristmill/coerce`
or `gristmill/fixtures` for the rest. Built by tsdown: ESM and CJS for every surface but `fixtures`,
which stays ESM-only because it reads `import.meta`. `files: ["dist"]` — the tarball no longer
carries source or tests.
