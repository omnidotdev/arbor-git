---
"@omnidotdev/arbor-git": patch
---

Branch and tag operations now always add their own `refs/heads/` or `refs/tags/` prefix and reject already qualified or invalid names, so a tag named `refs/heads/master` can no longer delete the default branch. The branch HEAD points to is never deleted, even when forced. `MergeChange` refuses histories with no common ancestor and takes a new `fast_forward_only` flag that refuses a diverged target instead of rewriting it. `CloneRepository` hands git exactly the host it pinned (a trailing dot could previously bypass the pin), kills a clone after 10 minutes, and never stores credentials in the clone's remote URL. New and cloned repositories keep reflogs (`core.logAllRefUpdates=always`); `scripts/enable-reflogs.sh` (dry run by default) enables them on existing repositories
