---
name: add-surface
description: Add a public surface (subpath export) to the gristmill package — tsdown entry, exports map, publishConfig, README row, and the smoke check that proves it resolves under ESM and CJS. Trigger phrases: "add a surface", "new subpath", "new export", "expose X from the package".
---

# Add a surface

A surface here is a subpath export of `packages/gristmill`, not a new package. `gristmill/parsers`
is the living reference — if this skill and that surface disagree, the surface wins.

## Step 1 — Decide whether it is one

A surface earns its own subpath when a consumer would import it without importing the pipeline:
parsers, sources, coerce and fixtures each pass that test. Anything the pipeline itself calls
belongs in `.` — adding an export is a public promise, and the package has five of them on purpose.

## Step 2 — Write the code

- `src/<name>/index.ts` re-exports the public API only:
  `export { thing, type ThingOptions } from "./thing.ts";`
- `src/<name>/<feature>.ts` and `src/<name>/<feature>.spec.ts` sit side by side. Tests are
  unreachable from the entry, which is why `files: ["dist"]` cannot ship them.
- Relative imports carry `.ts`. Cross-surface imports are relative too — `../coerce/index.ts`, never
  the package's own name.

## Step 3 — Wire it into all four places

Miss one and it either fails to resolve, or resolves in the workspace and 404s for a consumer.

1. `tsdown.config.ts` — add `"src/<name>/index.ts"` to the **first** config's `entry` (ESM+CJS).
   Only add it to the second config if it needs `import.meta` at runtime, which makes it ESM-only.
2. `package.json` `exports` — `"./<name>": "./src/<name>/index.ts"` (the development map).
3. `package.json` `publishConfig.exports` —
   `"./<name>": { "import": "./dist/<name>/index.mjs", "require": "./dist/<name>/index.cjs" }`,
   or a bare `.mjs` string if it is ESM-only.
4. `packages/gristmill/README.md` — one row in the surface table, and the root `README.md` if the
   surface changes what the package is.

## Step 4 — Verify

```bash
pnpm test                     # 267+ green, from source, no build needed
pnpm typecheck
pnpm check
pnpm --filter gristmill build
```

Then prove the published shape, which the workspace cannot tell you:

```bash
cd packages/gristmill && pnpm pack --pack-destination /tmp
cd /tmp && npm init -y >/dev/null && npm i ./gristmill-*.tgz
node -e 'import("gristmill/<name>").then(m => console.log(Object.keys(m)))'
node -e 'console.log(Object.keys(require("gristmill/<name>")))'   # skip if ESM-only
```

`pnpm pack` applies `publishConfig`, so the tarball's manifest is the one a consumer gets. Check it
lists `dist` only and no `.spec.` file survives:

```bash
tar -tzf /tmp/gristmill-*.tgz | grep -c spec    # must print 0
```

## Step 5 — Changeset

```md
---
"gristmill": minor
---

Add the `gristmill/<name>` surface: <what a caller gets>
```

## Step 6 — Report

Name the surface, its exports, which config it went in and why, and the results of every command
above — including the tarball checks. Say what was skipped and why.
