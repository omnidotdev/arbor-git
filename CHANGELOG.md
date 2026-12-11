# @omnidotdev/arbor-git

## 0.2.0

### Minor Changes

- [#14](https://github.com/omnidotdev/arbor-git/pull/14) [`8b4d91c`](https://github.com/omnidotdev/arbor-git/commit/8b4d91c83a6918067f519e4ae6416fafac79e10a) Thanks [@coopbri](https://github.com/coopbri)! - Adds the RPCs arbor-api needs to stop reading its own outdated repository copies: `GetMergeBase`, `RecordMergeIntent` (create-only, under `refs/arbor/merge-intent/`), `GetRepositorySize` (no history walk, for storage limits), and `CloneRepository`. `CloneRepository` accepts only http(s) remotes whose host resolves to public addresses, pins git to the vetted address, and never follows redirects or proxies, so it cannot be used to reach internal hosts. `GetTree` and `GetBlob` now return `NOT_FOUND` for a missing repository, ref, object, or path (and `INTERNAL` only for real failures), so callers can tell an absent file from a failed read

### Patch Changes

- [#14](https://github.com/omnidotdev/arbor-git/pull/14) [`8b4d91c`](https://github.com/omnidotdev/arbor-git/commit/8b4d91c83a6918067f519e4ae6416fafac79e10a) Thanks [@coopbri](https://github.com/coopbri)! - Branch and tag operations now always add their own `refs/heads/` or `refs/tags/` prefix and reject already qualified or invalid names, so a tag named `refs/heads/master` can no longer delete the default branch. The branch HEAD points to is never deleted, even when forced. `MergeChange` is now fast-forward only: a target that has moved on is refused as out of date and one with no common ancestor as unrelated, instead of getting a merge commit that took the change's tree and dropped the target's own work. `CloneRepository` hands git exactly the host it pinned (a trailing dot could previously bypass the pin), kills a clone after 10 minutes, and never stores credentials in the clone's remote URL. New and cloned repositories keep reflogs (`core.logAllRefUpdates=always`); `scripts/enable-reflogs.sh` (dry run by default) enables them on existing repositories
