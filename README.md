<div align="center">
  <h1 align="center">arbor-git</h1>

[Docs](https://docs.omni.dev/armory/arbor) | [Feedback](https://backfeed.omni.dev/workspaces/omni/projects/arbor) | [Discord](https://discord.gg/omnidotdev) | [X](https://x.com/omnidotdev) | [Threads](https://www.threads.com/@omnidotdev)

</div>

**arbor-git** is the Git backend for Arbor: a daemon that exposes [gitoxide](https://github.com/GitoxideLabs/gitoxide)-powered repository operations over gRPC, alongside an HTTP server for health checks.

## Trust boundary

arbor-git performs **no authentication or authorization of its own**. It fully trusts its single caller, arbor-api:

- Read operations (commits, refs, trees, diffs) are unauthenticated and unfiltered; any caller that can reach the gRPC port can read any repository on disk
- The only access control enforced here is push confinement, and even that is driven entirely by the scope-match patterns arbor-api passes in per request
- `CommitFiles` writes a commit straight onto a branch and runs no hooks (no pre-receive), so path scope, ref scope and branch protection are for arbor-api to check before calling it. arbor-git only refuses malformed paths and moves the branch with an atomic compare-and-swap: an update must build on the branch's current head (always a fast-forward), and the new objects reach the repository only while the branch lock is held with the swap verified, so a refused or lost write leaves nothing behind. A commit carries at most 100 files, 16 MiB each and 24 MiB in all, and the gRPC server accepts messages up to 32 MiB (above the 4 MiB default) so the largest commit fits one request. A caller must raise its own send limit to match. At most 8 commits run at once (more are refused with `RESOURCE_EXHAUSTED`), one at a time per repository
- `CloneRepository` fetches the remote URL it is given, so it vets that URL itself: http and https only (never a local path, `file://`, ssh or a transport helper), and only when every address the host resolves to is publicly routable (no loopback, private, link-local, shared/CGNAT, cluster or reserved address). git is pinned to the vetted address (for the normalized host name it is handed) and runs with redirects and proxies off, so the fetch cannot be re-resolved or bounced to an internal host. A clone is killed after 10 minutes, and the stored `remote.origin.url` never keeps credentials

Because of this, arbor-git **must be network-isolated so that only arbor-api can reach it** (private cluster network, no ingress). It is **not to be exposed publicly** under any circumstances. Authentication, per-user authorization, and rate limiting all live in arbor-api, which is the sole trusted client.

## Prerequisites

- [Rust](https://rustup.rs) 1.94+ (edition 2024)
- [protobuf](https://protobuf.dev) compiler (`protoc`) for gRPC codegen

## Setup

```sh
cp .env.local.template .env.local
cargo build
```

## Run

```sh
cargo run
```

Configuration is read from the environment (see `.env.local.template`):

| Variable | Default | Description |
| --- | --- | --- |
| `GRPC_PORT` | `50051` | Port for the gRPC service |
| `HTTP_PORT` | `8080` | Port for the HTTP server |
| `STORAGE_PATH` | `./data/repositories` | On-disk root for repository storage |
| `GIT_DEFAULT_BRANCH` | `main` | Default branch for newly created repositories |
| `GIT_MAX_REPO_SIZE` | `1073741824` | Maximum repository size in bytes (default 1 GiB) |
| `RUST_LOG` | `arbor_git=info` | Log filter (see [tracing](https://docs.rs/tracing-subscriber)) |

## Storage layout

A repository lives at `{STORAGE_PATH}/{owner}/{name}.git`. The owner `_id` holds repositories stored under their id, `_id/{uuid}.git`, and accepts only lowercase, hyphenated UUIDs as names.

`MoveRepositoryStorage` moves a repository between its owner path and its id path. It waits for running pushes and other writes, answers `BUSY` when they take too long, refuses when both paths exist, and is safe to repeat. Set `dry_run` to see the outcome without changing anything. The waiting is kept in memory, so run only one `arbor-git` process per storage root.

## Diagnostics

The HTTP server exposes health endpoints:

```sh
curl http://localhost:8080/health   # liveness, returns "OK"
curl http://localhost:8080/ready    # readiness, checks storage path
```

Probe the gRPC service (requires [grpcurl](https://github.com/fullstorydev/grpcurl)):

```sh
grpcurl -plaintext localhost:50051 list
```

Increase log verbosity for either server:

```sh
RUST_LOG=arbor_git=debug,tower_http=debug cargo run
```

## Development

```sh
cargo build   # build
cargo test    # test
cargo clippy  # lint
cargo fmt     # format
```

## License

The code in this repository is licensed under Apache 2.0, &copy; [Omni LLC](https://omni.dev). See [LICENSE.md](LICENSE.md) for more information.
