# Changesets

A changeset is one markdown file describing a change and the bump it deserves. `pnpm changeset`
writes one; the release workflow turns whatever has accumulated into a version bump and a changelog.

Only `gristmill` is versioned here — `@gristmill/bench` and the examples are private and never
released, so a change confined to them needs no changeset.

```md
---
"gristmill": minor
---

What changed, from the caller's side.
```
