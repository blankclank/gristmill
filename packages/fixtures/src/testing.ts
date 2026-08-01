// Test helpers. Deliberately not exported from the package index.

import { feed, type FeedOptions } from "./stream.ts";

/** Whole feed as a string. Fine for a 500-row assertion, catastrophic on a real feed. */
export async function feedText(opts: FeedOptions = {}): Promise<string> {
  return new Response(feed(opts)).text();
}
