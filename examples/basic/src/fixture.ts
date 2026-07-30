import { spawn } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

/**
 * Runs the fixture feed server in a child process.
 *
 * It has to be a separate process. An in-process server shares this event loop,
 * so generating the feed starves the code reading it, and every number the
 * pipeline reports becomes a measurement of that instead: time-to-first-row went
 * 48ms -> 2738ms and peak RSS 183MB -> 753MB on an identical 400k feed.
 */
export async function startFixture(): Promise<{ origin: string; kill: () => void }> {
  // Resolved through the workspace, not by counting ../ up to the repo root.
  const server = fileURLToPath(import.meta.resolve("@gristmill/fixtures/server"));
  const port = 8000 + Math.floor(Math.random() * 1000);
  const origin = `http://localhost:${port}`;

  // `process.execPath`, not "node": the child must be the same runtime as the
  // parent, whatever is on PATH.
  const proc = spawn(process.execPath, [server], {
    env: { ...process.env, PORT: String(port) },
    stdio: ["ignore", "ignore", "inherit"],
  });

  for (let i = 0; i < 100; i++) {
    try {
      await fetch(`${origin}/`);
      return { origin, kill: () => void proc.kill() };
    } catch {
      await sleep(20);
    }
  }
  proc.kill();
  throw new Error(`fixture server never came up on ${port}`);
}
