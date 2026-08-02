import type { StandardSchemaV1 } from "@standard-schema/spec";

/** The schema's field names, values left to it. A schema declaring no input checks nothing. */
export type Draft<In> = unknown extends In ? unknown : { [K in keyof In]: unknown };

export type IssueSummary = {
  /** Rows that failed. One row can raise several issues. */
  rows: number;
  sample: { row: number; path: string; message: string }[];
  /** Needs no cap: paths come from the schema, not the feed. */
  byPath: Record<string, number>;
};

export const emptyIssues = (): IssueSummary => ({ rows: 0, sample: [], byPath: {} });

const pathOf = (issue: StandardSchemaV1.Issue): string =>
  issue.path?.map((p) => String(typeof p === "object" ? p.key : p)).join(".") ?? "";

/**
 * Never throws on a bad row: a stack trace per row is the cost when a whole feed is bad.
 * Sync validators are not awaited either — `await` on a plain value costs a microtask.
 */
export async function validateBatch<Out>(
  schema: StandardSchemaV1<unknown, Out>,
  inputs: unknown[],
  firstRow: number,
  issues: IssueSummary,
  sampleLimit: number,
): Promise<Out[]> {
  // Bound, not just hoisted: a class-based schema calling `this` throws once detached.
  const props = schema["~standard"];
  const validate = props.validate.bind(props);
  const out: Out[] = [];

  for (let i = 0; i < inputs.length; i++) {
    const maybe = validate(inputs[i]);
    const result = isPromise(maybe) ? await maybe : maybe;

    if (result.issues) {
      issues.rows++;
      for (const issue of result.issues) {
        const path = pathOf(issue);
        issues.byPath[path] = (issues.byPath[path] ?? 0) + 1;
        if (issues.sample.length < sampleLimit) {
          issues.sample.push({ row: firstRow + i, path, message: issue.message });
        }
      }
    } else {
      out.push(result.value);
    }
  }
  return out;
}

const isPromise = <T>(v: T | Promise<T>): v is Promise<T> =>
  typeof (v as Promise<T>)?.then === "function";
