import { defineConfig } from "tsdown";

// Two configs, one package. The fixtures entries read `import.meta.resolve` and
// `import.meta.main`, neither of which survives a CJS emit, so they ship ESM only.
export default defineConfig([
	{
		entry: [
			"src/index.ts",
			"src/parsers/index.ts",
			"src/sources/index.ts",
			"src/coerce/index.ts",
		],
		format: ["esm", "cjs"],
		dts: true,
		exports: false, // hand-written in package.json: two configs cannot both own the map
		clean: false,
		sourcemap: true,
	},
	{
		entry: [
			"src/fixtures/index.ts",
			"src/fixtures/server.ts",
			"src/fixtures/serve.ts",
			"src/fixtures/spawn.ts",
		],
		format: ["esm"],
		// Its own outDir, or `src/fixtures/index.ts` would emit `dist/index.mjs` and collide
		// with the root entry's.
		outDir: "dist/fixtures",
		dts: true,
		exports: false, // hand-written in package.json: two configs cannot both own the map
		clean: false,
		sourcemap: true,
	},
]);
