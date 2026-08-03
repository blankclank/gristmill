// The server as a child process. In-process, the generator starves the reader and
// every number measures that instead.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

/** Take it with `using` — disposal kills the child. */
export async function startFixture(): Promise<{ origin: string } & Disposable> {
  // Source in this repo, dist in an install: the sibling carries this file's own extension.
  const ext = import.meta.url.endsWith(".ts") ? ".ts" : ".js";
  const server = fileURLToPath(import.meta.resolve(`./server${ext}`));

  const proc = spawn(process.execPath, [server], {
    env: { ...process.env, PORT: "0" },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const dispose = () => void proc.kill();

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
  return { origin, [Symbol.dispose]: dispose };
}
