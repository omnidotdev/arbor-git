# @omnidotdev/arbor-git

## 0.3.0

### Minor Changes

- [#19](https://github.com/omnidotdev/arbor-git/pull/19) [`52552e3`](https://github.com/omnidotdev/arbor-git/commit/52552e3c7ab9e45a280eec71723df62002bed651) Thanks [@coopbri](https://github.com/coopbri)! - Add an operation that commits file changes to a branch, refusing if the branch moved.

- [#22](https://github.com/omnidotdev/arbor-git/pull/22) [`c007dcc`](https://github.com/omnidotdev/arbor-git/commit/c007dcc38158eef044d2eecd88bfa21e21f5e0fb) Thanks [@coopbri](https://github.com/coopbri)! - Repositories can now be stored under their id, and an existing repository can be moved there once running pushes have finished.

### Patch Changes

- [#17](https://github.com/omnidotdev/arbor-git/pull/17) [`8c4f336`](https://github.com/omnidotdev/arbor-git/commit/8c4f3361dbe5026274e5fe2a9cf351c78a706f7a) Thanks [@coopbri](https://github.com/coopbri)! - Updates dependencies to fix 18 published security advisories: TLS (`rustls` 0.23.49, `rustls-webpki` 0.103.17, `webpki-root-certs` 1.0.12), QUIC (`quinn-proto` 0.11.19, `quinn-udp` 0.5.16), `serde_json` 1.0.157, `url` 2.5.9, and `pulldown-cmark` 0.13.6. Also moves `tokio`, `rustix`, and `faster-hex` past releases flagged as unsound

- [#21](https://github.com/omnidotdev/arbor-git/pull/21) [`f97b69e`](https://github.com/omnidotdev/arbor-git/commit/f97b69ed9b4e2fda2f06ccd1421f520298389da7) Thanks [@coopbri](https://github.com/coopbri)! - Requests naming a repository owner or name that is not a single plain path segment are now refused as invalid, so no request can reach a path outside that owner's directory.

- [#19](https://github.com/omnidotdev/arbor-git/pull/19) [`52552e3`](https://github.com/omnidotdev/arbor-git/commit/52552e3c7ab9e45a280eec71723df62002bed651) Thanks [@coopbri](https://github.com/coopbri)! - A token's path patterns can now exclude paths with a leading `!`, so a token can write everywhere except the files it lists.

## 0.2.0

### Minor Changes

- [#14](https://github.com/omnidotdev/arbor-git/pull/14) [`8b4d91c`](https://github.com/omnidotdev/arbor-git/commit/8b4d91c83a6918067f519e4ae6416fafac79e10a) Thanks [@coopbri](https://github.com/coopbri)! - Adds the RPCs arbor-api needs to stop reading its own outdated repository copies: `GetMergeBase`, `RecordMergeIntent` (create-only, under `refs/arbor/merge-intent/`), `GetRepositorySize` (no history walk, for storage limits), and `CloneRepository`. `CloneRepository` accepts only http(s) remotes whose host resolves to public addresses, pins git to the vetted address, and never follows redirects or proxies, so it cannot be used to reach internal hosts. `GetTree` and `GetBlob` now return `NOT_FOUND` for a missing repository, ref, object, or path (and `INTERNAL` only for real failures), so callers can tell an absent file from a failed read

### Patch Changes

- [#14](https://github.com/omnidotdev/arbor-git/pull/14) [`8b4d91c`](https://github.com/omnidotdev/arbor-git/commit/8b4d91c83a6918067f519e4ae6416fafac79e10a) Thanks [@coopbri](https://github.com/coopbri)! - Branch and tag operations now always add their own `refs/heads/` or `refs/tags/` prefix and reject already qualified or invalid names, so a tag named `refs/heads/master` can no longer delete the default branch. The branch HEAD points to is never deleted, even when forced. `MergeChange` is now fast-forward only: a target that has moved on is refused as out of date and one with no common ancestor as unrelated, instead of getting a merge commit that took the change's tree and dropped the target's own work. `CloneRepository` hands git exactly the host it pinned (a trailing dot could previously bypass the pin), kills a clone after 10 minutes, and never stores credentials in the clone's remote URL. New and cloned repositories keep reflogs (`core.logAllRefUpdates=always`); `scripts/enable-reflogs.sh` (dry run by default) enables them on existing repositories
