---
"@omnidotdev/arbor-git": patch
---

Branch and tag operations now always add their own `refs/heads/` or `refs/tags/` prefix and reject already qualified or invalid names, so a tag named `refs/heads/master` can no longer delete the default branch. The branch HEAD points to is never deleted, even when forced. `MergeChange` is now fast-forward only: a target that has moved on is refused as out of date and one with no common ancestor as unrelated, instead of getting a merge commit that took the change's tree and dropped the target's own work. `CloneRepository` hands git exactly the host it pinned (a trailing dot could previously bypass the pin), kills a clone after 10 minutes, and never stores credentials in the clone's remote URL. New and cloned repositories keep reflogs (`core.logAllRefUpdates=always`); `scripts/enable-reflogs.sh` (dry run by default) enables them on existing repositories
