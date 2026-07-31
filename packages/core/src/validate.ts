import type { StandardSchemaV1 } from "@standard-schema/spec";

/**
 * What a run learned about the rows it rejected. `sample` is capped so a feed
 * where every row fails can't OOM the process reporting on it; `byPath` is
 * bounded already, since paths come from the schema.
 */
export type IssueSummary = {
  /** Rows that failed. One row can raise several issues. */
  rows: number;
  sample: { row: number; path: string; message: string }[];
  byPath: Record<string, number>;
};

export const emptyIssues = (): IssueSummary => ({ rows: 0, sample: [], byPath: {} });

const pathOf = (issue: StandardSchemaV1.Issue): string =>
  issue.path?.map((p) => String(typeof p === "object" ? p.key : p)).join(".") ?? "";

/**
 * Validate a batch into rows that passed and a bounded record of what didn't.
 *
 * Never throws on a bad row: exception construction captures a stack trace, and
 * a bad feed is all bad rows. Sync validators are not awaited either — `await`
 * on a plain value still costs a microtask per row.
 */
export async function validateBatch<Out>(
  schema: StandardSchemaV1<unknown, Out>,
  inputs: unknown[],
  firstRow: number,
  issues: IssueSummary,
  sampleLimit: number,
): Promise<Out[]> {
  // Bound, not just hoisted: the spec doesn't require validate to be a closure,
  // and a class-based schema calling `this` throws the moment it's detached.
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
