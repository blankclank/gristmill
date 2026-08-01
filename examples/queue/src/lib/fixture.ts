// Deliberately this example's own copy: an example that imports another example's
// internals stops being a thing you can read top to bottom, or lift out whole.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

/**
 * A child process, not in-process: the generator otherwise starves the reader and
 * every number measures that instead. Take it with `using` — disposal kills the child.
 *
 * `signal` aborts when the child exits, so a feed that dies mid-import fails the run
 * as a cancellation rather than as whatever undici makes of a closed socket.
 */
export async function startFixture(): Promise<
  { origin: string; signal: AbortSignal } & Disposable
> {
  const server = fileURLToPath(import.meta.resolve("@gristmill/fixtures/server"));

  const proc = spawn(process.execPath, [server], {
    env: { ...process.env, PORT: "0" },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const dispose = () => void proc.kill();

  // Fires on our own kill() too, but only after the run has already returned.
  const dying = new AbortController();
  proc.once("exit", () => dying.abort(new Error("fixture server exited mid-run")));

  const lines = createInterface({ input: proc.stdout });
  const [banner] = await once(lines, "line", { signal: AbortSignal.timeout(10_000) }).catch(() => {
    dispose();
    throw new Error("fixture server never printed its origin");
  });
  lines.close();
  proc.stdout.resume();

  const origin = String(banner).match(/http:\/\/\S+/)?.[0];
  if (origin === undefined) {
    dispose();
    throw new Error(`fixture server said something unexpected: ${banner}`);
  }
  return { origin, signal: dying.signal, [Symbol.dispose]: dispose };
}

/** Fraction of rows the fixture makes invalid on purpose. */
const BAD = 0.001;

export const csvFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&fields=` +
  "id,title,price:priceLocale,currency,stock,availability:availabilityMessy," +
  "updatedAt,img:additionalImage[3]";
