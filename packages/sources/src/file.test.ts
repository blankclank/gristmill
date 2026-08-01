import { mkdtempSync, rmSync, writeFileSync, utimesSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { after, test } from "node:test";
import assert from "node:assert/strict";
import { SourceChanged } from "@gristmill/core";
import { fileSource } from "./file.ts";
import { drain } from "./testing.ts";

const dir = mkdtempSync(join(tmpdir(), "gristmill-file-"));
after(() => rmSync(dir, { recursive: true, force: true }));

const src = fileSource();
const write = (name: string, body: string) => {
  const path = join(dir, name);
  writeFileSync(path, body);
  return path;
};

test("stat: a file always knows its size and always takes ranges", async () => {
  const s = await src.stat({ uri: write("sized.csv", "x".repeat(1234)) });
  assert.equal(s.size, 1234);
  assert.equal(s.acceptsRanges, true);
  assert.ok(s.etag, "no etag, so SourceChanged could never fire");
});

test("open: full read is the whole file, and brings the stat with it", async () => {
  const path = write("whole.csv", "id,title\n1,a\n2,b\n");
  const open = await src.open({ uri: path });
  assert.deepEqual(open.stat, await src.stat({ uri: path }));
  assert.equal(new TextDecoder().decode(await drain(open)), "id,title\n1,a\n2,b\n");
});

test("open: a file:// URL and a bare path are the same source", async () => {
  const path = write("url.csv", "hello");
  const viaUrl = await drain(await src.open({ uri: pathToFileURL(path).href }));
  assert.deepEqual(viaUrl, await drain(await src.open({ uri: path })));
});

test("open: ranged reads splice back into the whole file", async () => {
  // Deliberately the same assertion the HTTP suite makes: resume depends on the
  // two adapters agreeing byte for byte.
  const path = write("ranged.bin", "abcdefghij");
  const whole = await drain(await src.open({ uri: path }));

  const a = await drain(await src.open({ uri: path }, { start: 0, end: 3 }));
  const b = await drain(await src.open({ uri: path }, { start: 4 }));
  assert.equal(new TextDecoder().decode(a), "abcd");
  assert.equal(new TextDecoder().decode(b), "efghij");
  assert.deepEqual(new Uint8Array([...a, ...b]), whole);
});

test("open: a range past the end fails instead of reading nothing", async () => {
  const path = write("short.bin", "abc");
  await assert.rejects(src.open({ uri: path }, { start: 3 }), /past the end/);
});

test("open: a pinned etag refuses a file that changed underneath it", async () => {
  const path = write("pinned.csv", "one");
  const { etag } = await src.stat({ uri: path });

  // Same bytes, so only mtime moves — the case a content check would miss and
  // a resume would splice straight through.
  utimesSync(path, new Date(), new Date(Date.now() + 5000));
  await assert.rejects(src.open({ uri: path, etag }), SourceChanged);

  const fresh = await src.stat({ uri: path });
  assert.equal((await drain(await src.open({ uri: path, etag: fresh.etag }))).byteLength, 3);
});

test("open: a missing file fails loudly", async () => {
  await assert.rejects(src.open({ uri: join(dir, "nope.csv") }), /ENOENT/);
});

test("open: a directory fails from open, not from the read", async () => {
  await assert.rejects(src.open({ uri: dir }), /not a file/);
});
