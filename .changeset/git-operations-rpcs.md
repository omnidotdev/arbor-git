---
"@omnidotdev/arbor-git": minor
---

Adds the RPCs arbor-api needs to stop reading its own outdated repository copies: `GetMergeBase`, `RecordMergeIntent` (create-only, under `refs/arbor/merge-intent/`), `GetRepositorySize` (no history walk, for storage limits), and `CloneRepository`. `CloneRepository` accepts only http(s) remotes whose host resolves to public addresses, pins git to the vetted address, and never follows redirects or proxies, so it cannot be used to reach internal hosts. `GetTree` and `GetBlob` now return `NOT_FOUND` for a missing repository, ref, object, or path (and `INTERNAL` only for real failures), so callers can tell an absent file from a failed read
