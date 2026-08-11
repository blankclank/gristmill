#!/usr/bin/env node
// Which driver lets a gzipped source backpressure. DESIGN.md "Bounded memory" has the results.
//
//   pnpm bench:decompress [rows] [chunkBytes]
//
// The consumer stops after the first output chunk; what it read anyway is the answer.

import { decompressed } from "gristmill";
import { feed } from "gristmill/fixtures";

const ROWS = Number(process.argv[2] ?? 200_000);
/** 64 KB is what an HTTP body hands over; the rest of the sweep starves the inflater on purpose. */
const CHUNKS = process.argv[3]
	? [Number(process.argv[3])]
	: [64 * 1024, 8 * 1024, 512];
/** Long enough that a drain finishes inside it, so the two answers cannot be confused. */
const STALL_MS = 250;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const bytesOf = async (s: ReadableStream<Uint8Array>) =>
	new Uint8Array(await new Response(s).arrayBuffer());

function counting(bytes: Uint8Array, chunk: number) {
	let at = 0;
	let chunks = 0;
	const total = Math.ceil(bytes.byteLength / chunk);
	const stream = new ReadableStream<Uint8Array>({
		pull(c) {
			if (at >= bytes.byteLength) return c.close();
			c.enqueue(bytes.subarray(at, at + chunk));
			at += chunk;
			chunks++;
		},
	});
	return { stream, total, read: () => chunks };
}

type Driver = (
	s: ReadableStream<Uint8Array>,
) => ReadableStream<Uint8Array> | Promise<ReadableStream<Uint8Array>>;

const perDemand: Driver = (s) => decompressed(s, "gzip");

// @types/node 25 types the pair over `NonSharedUint8Array`; DecompressionStream is declared
// over `BufferSource`. One object at runtime, two spellings in the types.
type Gunzip = TransformStream<Uint8Array, Uint8Array>;
const gunzip = () => new DecompressionStream("gzip") as unknown as Gunzip;

const pipeThrough: Driver = (s) => s.pipeThrough(gunzip());

/** Feed only while the writable says it wants more — the transform's own backpressure. */
const readyGated: Driver = (s) => {
	const ds = gunzip();
	const writer = ds.writable.getWriter();
	const out = ds.readable.getReader();
	const inp = s.getReader();

	void (async () => {
		for (;;) {
			await writer.ready;
			const { done, value } = await inp.read();
			if (done) return writer.close();
			void writer.write(value).catch(() => {});
		}
	})().catch(() => {});

	return new ReadableStream<Uint8Array>({
		async pull(c) {
			const r = await out.read();
			if (r.done) return c.close();
			c.enqueue(r.value);
		},
		cancel: (reason) =>
			void Promise.all([inp.cancel(reason), out.cancel(reason)]),
	});
};

async function stallAfterFirstChunk(
	bytes: Uint8Array,
	chunk: number,
	drive?: Driver,
) {
	const src = counting(bytes, chunk);
	const reader = (drive ? await drive(src.stream) : src.stream).getReader();
	let out = 0;
	let readAt = -1;

	const deadline = sleep(STALL_MS * 20).then(() => "deadlock" as const);
	const run = (async () => {
		for (;;) {
			const { done, value } = await reader.read();
			if (done) break;
			out += value.byteLength;
			if (readAt === -1) {
				await sleep(STALL_MS);
				readAt = src.read();
			}
		}
		return "ok" as const;
	})();

	const outcome = await Promise.race([run, deadline]);
	return { outcome, out, readAt, total: src.total };
}

const plain = await bytesOf(feed({ rows: ROWS }));
const gz = await bytesOf(
	new Blob([plain]).stream().pipeThrough(new CompressionStream("gzip")),
);

console.log(
	`Node ${process.version}, ${ROWS.toLocaleString()} rows — ` +
		`${(plain.byteLength / 1e6).toFixed(1)} MB plain, ${(gz.byteLength / 1e6).toFixed(1)} MB gzipped, ` +
		`${STALL_MS} ms stall\n`,
);

const cases: [string, Uint8Array, Driver?][] = [
	["plain source (control)", plain, undefined],
	["ours (shipping)", gz, perDemand],
	["pipeThrough (replaced)", gz, pipeThrough],
	["writer.ready-gated feed", gz, readyGated],
];

for (const chunk of CHUNKS) {
	console.log(
		`${`${chunk / 1024} KB chunks`.padEnd(30)} ${"source read".padStart(14)} ${"output".padStart(11)}  verdict`,
	);
	for (const [name, bytes, drive] of cases) {
		const r = await stallAfterFirstChunk(bytes, chunk, drive);
		const verdict =
			r.outcome === "deadlock"
				? "DEADLOCK — no output inside the stall"
				: r.out !== plain.byteLength
					? `WRONG — ${r.out} bytes out, wanted ${plain.byteLength}`
					: r.readAt === r.total
						? "drains the whole source"
						: "holds the source";
		console.log(
			`${name.padEnd(30)} ${`${r.readAt}/${r.total}`.padStart(14)} ` +
				`${(r.out / 1e6).toFixed(1).padStart(8)} MB  ${verdict}`,
		);
	}
	console.log();
}
