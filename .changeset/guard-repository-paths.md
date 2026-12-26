---
"@omnidotdev/arbor-git": patch
---

Requests naming a repository owner or name that is not a single plain path segment are now refused as invalid, so no request can reach a path outside that owner's directory.
