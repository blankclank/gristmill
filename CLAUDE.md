# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

## Repository

A pnpm workspace holding one shippable package, `packages/gristmill`, plus a private bench and three
examples. Tooling matches `dotcom-dev/papi-core`: tsdown (ESM+CJS), vitest, biome (tabs, double
quotes), changesets. Run everything from the root:

- `pnpm test` · `pnpm typecheck` · `pnpm check` (biome) · `pnpm build` (tsdown)

## One package, five surfaces

`gristmill` publishes five entries rather than five packages: `.`, `./parsers`, `./sources`,
`./coerce`, `./fixtures` (plus `./fixtures/{server,serve,spawn}`). A new surface is a new tsdown
entry and a new export, not a new directory under `packages/` — see
`.claude/skills/add-surface`.

Three rules the layout depends on:

- **`files: ["dist"]`.** Only built code ships. Tests live beside their subject as
  `src/**/*.spec.ts` and are unreachable from any entry, so they cannot leak into a tarball.
- **Dev resolves to source, publish resolves to `dist`.** `exports` points at `src/*.ts` so
  `pnpm test`, `pnpm typecheck` and every example run with no build; `publishConfig` swaps in the
  `dist` map at pack time. This is the one deliberate divergence from papi-core, which lets tsdown
  own `exports` outright — there, nothing in the repo imports the package by name, so a
  build-before-typecheck never comes up. Here it would.
- **The exports map is hand-written.** Two tsdown configs cannot both own one `exports` field, and
  this package needs two (below). Every entry must appear in `exports`, `publishConfig.exports`, and
  the right tsdown config; the smoke check in the add-surface skill is what catches a miss.

## The two tsdown configs

`src/fixtures/*` is ESM-only: it reads `import.meta.resolve` and `import.meta.main`, and neither
survives a CJS emit. So the fixtures entries build separately, into `dist/fixtures/`, ESM only —
without that `outDir` their `index.ts` would emit `dist/index.mjs` and collide with the root entry.

Both configs run concurrently, so neither may `clean`; the package's `build` script removes `dist`
first.

## Conventions

- Relative imports carry the `.ts` extension — Node strips types, it does not resolve them, and
  `@tsconfig/node-ts` expects it.
- `exactOptionalPropertyTypes` and `noPropertyAccessFromIndexSignature` are off, as they are in
  papi-core's tsconfig.
- No redundant type annotations; comments keep the load-bearing line, not the rationale essay.
  `README.md` and `DESIGN.md` are authoritative and get rewritten wholesale — read the section
  before changing anything it describes.
- Examples run against `gristmill/fixtures` only. No network, no secrets, no captured feed data.

## Biome, and the three rules that are off

`biome.json` takes no comments, so the reasoning lives here. papi-core's config plus three
disables, each because the rule fires on a deliberate house idiom rather than a defect:

- `style/useBlockStatements` — 286 hits on single-line guards (`if (done) return;`,
  `for (…) if (row.id) n++;`), which is how the hot loops here are written.
- `style/noNonNullAssertion` — 157 hits, each at a point the surrounding code has already
  established the value: a regex that matched, an index inside a bounds check.
- `suspicious/noAssignInExpressions` — 15 hits: `while ((m = re.exec(s)))` in the XML parser, and
  the spies in the specs.

Everything else biome recommends is on, and `pnpm check` is green. Turning any of the three back on
is a config edit plus `pnpm check:fix --unsafe` — the fixes are mechanical, and large.

## Publishing

Nothing is published yet: the package is `private: true` and no registry is chosen. GitHub Packages
would tie the scope to the repository owner, so `@dotcom-dev/*` requires the repo to live in that
org. Until then the release workflow versions and changelogs but does not publish, and
`.github/workflows/release.yaml` names the three lines that would turn it on.
