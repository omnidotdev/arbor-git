use std::pin::Pin;

use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info, instrument};

use crate::git::{
    GitError, ID_OWNER, StorageConfig,
    commits::{CommitService, GitActor},
    diff::DiffService,
    locks::{InUse, MOVE_WAIT, StorageLocks},
    open_repo_by_name,
    operations::OperationsService,
    refs::{RefService, RefType as InternalRefType},
    repository::{MoveOutcome, RepositoryService},
    trees::TreeService,
    write::{CommitFilesInput, FileChange, FileEdit, commit_files},
};
use crate::proto::{
    AdvertiseRefsRequest, AdvertiseRefsResponse, BlobChunk, BlobInfo, CheckObjectsExistRequest,
    CheckObjectsExistResponse, CherryPickRequest, CherryPickResponse, CloneRepositoryRequest,
    CloneRepositoryResponse, Commit, CommitFilesRequest, CommitFilesResponse, CreateBranchRequest,
    CreateBranchResponse, CreateTagRequest, CreateTagResponse, DeleteBranchRequest,
    DeleteBranchResponse, DeleteRepositoryRequest, DeleteRepositoryResponse, DeleteTagRequest,
    DeleteTagResponse, DiffEntry, DiffLineType, DiffStatus, FileDiff, GetBlobInfoRequest,
    GetBlobRequest, GetCommitAncestorsRequest, GetCommitLogRequest, GetCommitRequest,
    GetDiffRequest, GetFileDiffRequest, GetMergeBaseRequest, GetMergeBaseResponse,
    GetRepositoryInfoRequest, GetRepositorySizeRequest, GetRepositorySizeResponse, GetTreeRequest,
    GetTreeResponse, GitSignature, InitRepositoryRequest, InitRepositoryResponse, ListRefsRequest,
    ListRefsResponse, MergeChangeRequest, MergeChangeResponse, MergeRequest, MergeResponse,
    MoveRepositoryStorageOutcome, MoveRepositoryStorageRequest, MoveRepositoryStorageResponse,
    RebaseRequest, RebaseResponse, ReceivePackRequest, ReceivePackResponse,
    RecordMergeIntentRequest, RecordMergeIntentResponse, Ref, RefType, RenameRepositoryRequest,
    RenameRepositoryResponse, RepositoryExistsRequest, RepositoryExistsResponse, RepositoryInfo,
    RepositoryPath, ResolveRefRequest, ResolveRefResponse, SetDefaultBranchRequest,
    SetDefaultBranchResponse, TreeEntry, TreeEntryMode, TreeEntryType, UploadPackRequest,
    UploadPackResponse, commit_file_change, git_service_server,
};

pub struct GitServiceImpl {
    /// Free `CommitFiles` slots (see [`MAX_CONCURRENT_COMMITS`])
    commit_slots: Arc<Semaphore>,
    /// One lock per repository, so commits to a repository run one at a time
    commit_locks: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    /// Keeps a repository's directory in place while work runs inside it
    storage_locks: StorageLocks,
    /// How long a move waits for that work before answering that it is busy
    move_wait: std::time::Duration,
    repo_service: RepositoryService,
    ref_service: RefService,
    commit_service: CommitService,
    tree_service: TreeService,
    diff_service: DiffService,
    ops_service: OperationsService,
    config: StorageConfig,
}

impl GitServiceImpl {
    pub fn new(config: StorageConfig) -> Self {
        Self::with_commit_limit(config, MAX_CONCURRENT_COMMITS)
    }

    /// The service with `commit_slots` concurrent `CommitFiles` calls
    pub fn with_commit_limit(config: StorageConfig, commit_slots: usize) -> Self {
        Self {
            commit_slots: Arc::new(Semaphore::new(commit_slots)),
            commit_locks: Arc::default(),
            storage_locks: StorageLocks::default(),
            move_wait: MOVE_WAIT,
            repo_service: RepositoryService::new(config.clone()),
            ref_service: RefService::new(config.clone()),
            commit_service: CommitService::new(config.clone()),
            tree_service: TreeService::new(config.clone()),
            diff_service: DiffService::new(config.clone()),
            ops_service: OperationsService::new(config.clone()),
            config,
        }
    }

    /// The service with another limit on how long a move waits
    #[must_use]
    pub const fn with_move_wait(mut self, move_wait: std::time::Duration) -> Self {
        self.move_wait = move_wait;
        self
    }
}

/// Run a git pack service (`upload-pack` or `receive-pack`) in stateless-RPC
/// mode over a repository, wiring a channel of request chunks to the process's
/// stdin and returning a channel of its stdout chunks. This is the same path a
/// smart-HTTP git server uses; the gRPC layer is only a transport for the raw
/// protocol bytes, so the real `git` implements the negotiation and packfile.
fn run_git_pack(
    service: &'static str,
    repo_path: &std::path::Path,
    stdin_rx: mpsc::Receiver<Vec<u8>>,
    in_use: Option<InUse>,
) -> Result<mpsc::Receiver<Result<Vec<u8>, Status>>, Status> {
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }

    let mut cmd = tokio::process::Command::new("git");
    cmd.arg(service).arg("--stateless-rpc").arg(repo_path);
    spawn_and_stream(cmd, service, stdin_rx, in_use)
}

/// Run `receive-pack` through the pre-receive boundary hook: point
/// `core.hooksPath` at it (via `-c`, the only form git honors here) and pass the
/// token's ref/path patterns and the repository's protected-branch patterns as
/// JSON env, so the hook enforces both against the actual pushed objects. `None`
/// ref/path patterns leave that dimension unconfined; `Some` (even empty) confines
/// it. Pushes with nothing to enforce use `run_git_pack` directly, so this path is
/// byte-for-byte the same as an unenforced push plus the hook.
fn run_enforced_receive_pack(
    repo_path: &std::path::Path,
    hooks_dir: &std::path::Path,
    bin_path: &std::path::Path,
    ref_patterns: Option<Vec<String>>,
    path_patterns: Option<Vec<String>>,
    protected_ref_patterns: &[String],
    stdin_rx: mpsc::Receiver<Vec<u8>>,
    in_use: Option<InUse>,
) -> Result<mpsc::Receiver<Result<Vec<u8>, Status>>, Status> {
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }

    let mut cmd = tokio::process::Command::new("git");
    cmd.arg("-c")
        .arg(format!("core.hooksPath={}", hooks_dir.display()))
        .arg("receive-pack")
        .arg("--stateless-rpc")
        .arg(repo_path)
        .env("ARBOR_GIT_BIN", bin_path);
    if let Some(patterns) = ref_patterns {
        cmd.env(
            "ARBOR_REF_PATTERNS",
            serde_json::to_string(&patterns).unwrap_or_else(|_| "[]".to_string()),
        );
    }
    if let Some(patterns) = path_patterns {
        cmd.env(
            "ARBOR_PATH_PATTERNS",
            serde_json::to_string(&patterns).unwrap_or_else(|_| "[]".to_string()),
        );
    }
    if !protected_ref_patterns.is_empty() {
        cmd.env(
            "ARBOR_PROTECTED_REF_PATTERNS",
            serde_json::to_string(protected_ref_patterns).unwrap_or_else(|_| "[]".to_string()),
        );
    }
    spawn_and_stream(cmd, "receive-pack", stdin_rx, in_use)
}

/// Spawn a prepared git pack command and bridge its stdio to channels: feed the
/// request chunks to stdin, stream stdout back, and surface a non-zero exit with
/// its stderr. Shared by the plain and confined runners so the transport is
/// identical. `in_use` is held until the process has exited, not just until the
/// caller stops listening, so the repository never moves under a running push.
fn spawn_and_stream(
    mut cmd: tokio::process::Command,
    service: &'static str,
    mut stdin_rx: mpsc::Receiver<Vec<u8>>,
    in_use: Option<InUse>,
) -> Result<mpsc::Receiver<Result<Vec<u8>, Status>>, Status> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Serve protocol v2, matching the ref advertisement (which runs under
    // version=2) and arbor-api's in-process path. Without this the pack process
    // defaults to v0 and rejects the client's v2 `command=ls-refs` request.
    let mut child = cmd
        .env("GIT_PROTOCOL", "version=2")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| Status::internal(format!("failed to spawn git {service}: {e}")))?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Status::internal("no stdin"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| Status::internal("no stdout"))?;

    // Forward request chunks to the process stdin, then close it (EOF)
    tokio::spawn(async move {
        while let Some(chunk) = stdin_rx.recv().await {
            if stdin.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = stdin.shutdown().await;
    });

    let (tx, rx) = mpsc::channel::<Result<Vec<u8>, Status>>(16);

    // Stream stdout back concurrently (draining it avoids a pipe-buffer deadlock
    // with stdin), then surface a non-zero exit with its stderr
    tokio::spawn(async move {
        let _in_use = in_use;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match stdout.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if tx.send(Ok(buf[..n].to_vec())).await.is_err() {
                        // Nobody is listening, but git may still be writing
                        drop(stdout);
                        let _ = child.wait().await;
                        return;
                    }
                }
                Err(e) => {
                    let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                    drop(stdout);
                    let _ = child.wait().await;
                    return;
                }
            }
        }

        match child.wait().await {
            Ok(status) if !status.success() => {
                let mut err = String::new();
                if let Some(mut stderr) = child.stderr.take() {
                    let _ = stderr.read_to_string(&mut err).await;
                }
                let _ = tx
                    .send(Err(Status::internal(format!(
                        "git {service} exited with {status}: {err}"
                    ))))
                    .await;
            }
            Err(e) => {
                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
            }
            _ => {}
        }
    });

    Ok(rx)
}

/// Produce a git Smart-HTTP ref advertisement for a repository, the bytes a
/// client fetches from `GET /info/refs?service=git-<service>` before negotiating.
/// Runs `git <service> --stateless-rpc --advertise-refs` under protocol v2 (the
/// same env the in-process path used), so the output is byte-compatible; the
/// caller prepends the `# service=` announcement. `service` is `upload-pack`
/// (fetch/clone) or `receive-pack` (push).
async fn run_advertise_refs(repo_path: &std::path::Path, service: &str) -> Result<Vec<u8>, Status> {
    if !matches!(service, "upload-pack" | "receive-pack") {
        return Err(Status::invalid_argument(
            "service must be upload-pack or receive-pack",
        ));
    }
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }

    let out = tokio::process::Command::new("git")
        .arg(service)
        .arg("--stateless-rpc")
        .arg("--advertise-refs")
        .arg(repo_path)
        .env("GIT_PROTOCOL", "version=2")
        .output()
        .await
        .map_err(|e| Status::internal(format!("failed to spawn git {service}: {e}")))?;

    if !out.status.success() {
        return Err(Status::internal(format!(
            "git {service} --advertise-refs failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )));
    }

    Ok(out.stdout)
}

/// Run a git plumbing command in a bare repository and return its output.
async fn git_plumbing(
    repo_path: &std::path::Path,
    args: &[&str],
) -> Result<std::process::Output, Status> {
    tokio::process::Command::new("git")
        .arg("--git-dir")
        .arg(repo_path)
        .args(args)
        .output()
        .await
        .map_err(|e| Status::internal(format!("failed to run git: {e}")))
}

/// Land a change onto a target branch, by fast-forward only: the target
/// advances to the change only when its tip is an ancestor of it. A target that
/// has moved on without the change is refused ("out-of-date") and one sharing
/// no history with it ("unrelated-histories"); a refusal leaves the target
/// untouched and returns an empty sha. There is deliberately no merge-commit
/// path: taking the change's tree over a diverged target would silently drop
/// work only the target has, and a real three-way merge does not exist yet.
/// Uses real git plumbing (`merge-base`, atomic `update-ref`). Returns
/// (resulting target tip, mode).
async fn merge_change(
    repo_path: &std::path::Path,
    commit_oid: &str,
    target_branch: &str,
) -> Result<(String, String), Status> {
    if !is_revision_arg(commit_oid) || !is_revision_arg(target_branch) {
        return Err(Status::invalid_argument("invalid commit or branch"));
    }
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }
    let target_ref = format!("refs/heads/{target_branch}");

    let target = git_plumbing(repo_path, &["rev-parse", "--verify", &target_ref]).await?;
    if !target.status.success() {
        return Err(Status::not_found("target branch not found"));
    }
    let target_sha = String::from_utf8_lossy(&target.stdout).trim().to_string();

    // The change is already contained in the target: nothing to advance
    let contained = git_plumbing(
        repo_path,
        &["merge-base", "--is-ancestor", commit_oid, &target_sha],
    )
    .await?;
    if contained.status.success() {
        return Ok((target_sha, "already-merged".to_string()));
    }

    // The change builds directly on the tip: fast-forward
    let fast_forward = git_plumbing(
        repo_path,
        &["merge-base", "--is-ancestor", &target_sha, commit_oid],
    )
    .await?;
    if fast_forward.status.success() {
        let updated = git_plumbing(
            repo_path,
            &["update-ref", &target_ref, commit_oid, &target_sha],
        )
        .await?;
        if !updated.status.success() {
            return Err(Status::internal("failed to advance the target branch"));
        }
        return Ok((commit_oid.to_string(), "fast-forward".to_string()));
    }

    // Diverged: refused, the target is never rewritten
    let base = git_plumbing(repo_path, &["merge-base", &target_sha, commit_oid]).await?;
    match base.status.code() {
        Some(0) => Ok((String::new(), "out-of-date".to_string())),
        Some(1) => Ok((String::new(), "unrelated-histories".to_string())),
        _ => Err(Status::not_found("change commit not found")),
    }
}

/// Refuse a repository whose owner or name fails [`crate::git::check_repository`],
/// so no RPC ever acts on a path outside that owner's directory
fn checked_repository(repo: RepositoryPath) -> Result<RepositoryPath, Status> {
    crate::git::check_repository(&repo.owner, &repo.name).map_err(|e| path_status(&e))?;
    Ok(repo)
}

/// Map an error from building a repository path to a gRPC status: a refused
/// owner or name is `INVALID_ARGUMENT`, anything else `INTERNAL`
fn path_status(err: &GitError) -> Status {
    match err {
        GitError::InvalidArgument(_) => Status::invalid_argument(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

/// Map a storage-layer error to a gRPC status. A missing repository, ref,
/// object or path is `NOT_FOUND`, so a caller can tell "absent" apart from a
/// failure; anything else is `INTERNAL`
fn git_error_status(err: &GitError) -> Status {
    match err {
        GitError::RepositoryNotFound { .. }
        | GitError::RefNotFound { .. }
        | GitError::ObjectNotFound { .. }
        | GitError::InvalidRef { .. } => Status::not_found(err.to_string()),
        GitError::RepositoryExists { .. } => Status::already_exists(err.to_string()),
        GitError::InvalidArgument(_) => Status::invalid_argument(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

/// Map a branch or tag write error to a gRPC status: a refused name (already
/// qualified, invalid, or the default branch) is `INVALID_ARGUMENT`, a missing
/// repository or ref is `NOT_FOUND`, anything else `INTERNAL`
fn ref_error_status(err: &GitError) -> Status {
    match err {
        GitError::InvalidArgument(_) | GitError::InvalidRef { .. } => {
            Status::invalid_argument(err.to_string())
        }
        GitError::RepositoryNotFound { .. } | GitError::RefNotFound { .. } => {
            Status::not_found(err.to_string())
        }
        _ => Status::internal(err.to_string()),
    }
}

/// Map a `CommitFiles` error to a gRPC status: a malformed request or a change
/// the parent tree cannot take is `INVALID_ARGUMENT`, a missing repository or
/// parent commit `NOT_FOUND`, a branch locked by another writer `ABORTED`, and
/// anything else `INTERNAL`
fn commit_files_error_status(err: &GitError) -> Status {
    match err {
        GitError::InvalidArgument(_) | GitError::InvalidRef { .. } => {
            Status::invalid_argument(err.to_string())
        }
        GitError::RepositoryNotFound { .. } | GitError::ObjectNotFound { .. } => {
            Status::not_found(err.to_string())
        }
        GitError::RefLocked { .. } => Status::aborted(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

/// Most `CommitFiles` calls the service runs at once; past it a call is
/// refused with `RESOURCE_EXHAUSTED` rather than queued, so a burst cannot pile
/// staged commits up in memory
pub const MAX_CONCURRENT_COMMITS: usize = 8;

/// Whether a caller-supplied revision can be passed to git as an argument
/// without being read as an option
fn is_revision_arg(rev: &str) -> bool {
    !rev.is_empty() && !rev.starts_with('-')
}

/// Whether a string is a full (SHA-1 or SHA-256) hex object id
fn is_full_object_id(oid: &str) -> bool {
    matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Resolve a revision to the commit it names, or `None` when it names none
async fn resolve_commit(repo_path: &std::path::Path, rev: &str) -> Result<Option<String>, Status> {
    if !is_revision_arg(rev) {
        return Ok(None);
    }
    let out = git_plumbing(
        repo_path,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{rev}^{{commit}}"),
        ],
    )
    .await?;
    Ok(out
        .status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string()))
}

/// The merge base (best common ancestor) of two revisions, or `None` when
/// either names no commit or they share no history. Uses `git merge-base`,
/// matching the in-process path arbor-api runs without this backend
async fn merge_base(
    repo_path: &std::path::Path,
    ref_a: &str,
    ref_b: &str,
) -> Result<Option<String>, Status> {
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }
    let (Some(a), Some(b)) = (
        resolve_commit(repo_path, ref_a).await?,
        resolve_commit(repo_path, ref_b).await?,
    ) else {
        return Ok(None);
    };

    let out = git_plumbing(repo_path, &["merge-base", &a, &b]).await?;
    match out.status.code() {
        Some(0) => Ok(Some(
            String::from_utf8_lossy(&out.stdout).trim().to_string(),
        )),
        // Exit 1 with no output: the commits share no history
        Some(1) => Ok(None),
        _ => Err(Status::internal("git merge-base failed")),
    }
}

/// Record a stacked-change merge intent as `refs/arbor/merge-intent/{change_id}`
/// pointing at `oid`. Create-only (`update-ref` with an empty old value), so an
/// existing intent is never moved and no branch or tag is touched. Returns true
/// when the intent now points at `oid` (newly written, or already there) and
/// false when it already points at another commit
async fn record_merge_intent(
    repo_path: &std::path::Path,
    change_id: &str,
    oid: &str,
) -> Result<bool, Status> {
    if !repo_path.exists() {
        return Err(Status::not_found("repository not found"));
    }
    if !is_full_object_id(oid) {
        return Err(Status::invalid_argument("oid must be a full object id"));
    }
    if !is_revision_arg(change_id) {
        return Err(Status::invalid_argument("invalid change id"));
    }
    let ref_name = format!("refs/arbor/merge-intent/{change_id}");
    let valid = git_plumbing(repo_path, &["check-ref-format", &ref_name]).await?;
    if !valid.status.success() {
        return Err(Status::invalid_argument("invalid change id"));
    }

    // Never record an intent for a commit the repository does not have
    let Some(commit) = resolve_commit(repo_path, oid).await? else {
        return Err(Status::not_found("commit not found"));
    };

    let created = git_plumbing(
        repo_path,
        &[
            "update-ref",
            "-m",
            "arbor: record merge intent",
            &ref_name,
            &commit,
            "",
        ],
    )
    .await?;
    if created.status.success() {
        return Ok(true);
    }

    // The intent exists already: idempotent only when it is the same commit
    let existing =
        git_plumbing(repo_path, &["rev-parse", "--verify", "--quiet", &ref_name]).await?;
    if existing.status.success() {
        return Ok(String::from_utf8_lossy(&existing.stdout).trim() == commit);
    }

    Err(Status::internal("failed to record the merge intent"))
}

/// How long a clone may run before it is killed and cleaned up
const CLONE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

/// Options for [`clone_repository`]
struct CloneOptions<'a> {
    depth: u32,
    single_branch: bool,
    /// Branch to clone (empty = the remote's HEAD)
    branch: &'a str,
    /// The `GIT_ALLOW_PROTOCOL` list, which also governs redirects and
    /// submodule-style indirections git might follow
    allowed_protocols: &'a str,
    /// Extra `git -c` settings (the vetted-remote pin and fetch hardening)
    git_config: &'a [String],
    /// What to record as `remote.origin.url` afterwards (the URL without
    /// credentials); `None` keeps git's own
    stored_url: Option<&'a str>,
    timeout: std::time::Duration,
}

/// Remove a clone target this call created, after the clone failed in a way
/// git could not clean up itself (killed on timeout, or post-clone setup
/// failed). The target did not exist before the call, so this never touches
/// another repository
async fn discard_failed_clone(repo_path: &std::path::Path) {
    if let Err(e) = tokio::fs::remove_dir_all(repo_path).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        error!(error = %e, "failed to remove a failed clone");
    }
}

/// Create a bare repository at `repo_path` by cloning `url`. Refuses an
/// existing target, so a clone never overwrites a repository. A clone that
/// runs past `timeout` is killed and its partial directory removed; on any
/// other git failure git removes the directory it created. Afterwards the
/// stored remote URL drops credentials and reflogs are enabled, matching
/// repositories created by `InitRepository`
async fn clone_repository(
    repo_path: &std::path::Path,
    url: &str,
    options: &CloneOptions<'_>,
) -> Result<(), Status> {
    if repo_path.exists() {
        return Err(Status::already_exists("repository already exists"));
    }

    let mut cmd = tokio::process::Command::new("git");
    // An inherited GIT_DIR would make clone write into that repository instead
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_ALLOW_PROTOCOL", options.allowed_protocols)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        // git's stderr may echo the URL and its credentials: never kept
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    // A proxy would resolve the host itself, past the vetted pin
    for proxy in [
        "http_proxy",
        "https_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
    ] {
        cmd.env_remove(proxy);
    }
    for setting in options.git_config {
        cmd.arg("-c").arg(setting);
    }
    cmd.args(["clone", "--bare", "--quiet"]);
    if options.depth > 0 {
        cmd.arg(format!("--depth={}", options.depth));
    }
    if options.single_branch {
        cmd.arg("--single-branch");
    }
    if !options.branch.is_empty() {
        cmd.arg(format!("--branch={}", options.branch));
    }
    cmd.arg("--").arg(url).arg(repo_path);

    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("failed to run git: {e}")))?;
    let Ok(waited) = tokio::time::timeout(options.timeout, child.wait()).await else {
        let _ = child.kill().await;
        discard_failed_clone(repo_path).await;
        error!("git clone timed out");
        return Err(Status::deadline_exceeded("clone timed out"));
    };
    let status = waited.map_err(|e| Status::internal(format!("failed to run git: {e}")))?;
    if !status.success() {
        error!(status = %status, "git clone failed");
        return Err(Status::internal("clone failed"));
    }

    let mut settings = vec![("core.logAllRefUpdates", "always")];
    if let Some(stored) = options.stored_url {
        settings.push(("remote.origin.url", stored));
    }
    for (key, value) in settings {
        let set = git_plumbing(repo_path, &["config", key, value]).await?;
        if !set.status.success() {
            discard_failed_clone(repo_path).await;
            return Err(Status::internal("clone failed"));
        }
    }

    Ok(())
}

type StreamResult<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl git_service_server::GitService for GitServiceImpl {
    // ========================================================================
    // Repository Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn init_repository(
        &self,
        request: Request<InitRepositoryRequest>,
    ) -> Result<Response<InitRepositoryResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        let default_branch = if req.default_branch.is_empty() {
            None
        } else {
            Some(req.default_branch.as_str())
        };

        match self
            .repo_service
            .init(&repo.owner, &repo.name, default_branch)
        {
            Ok(path) => {
                info!(owner = %repo.owner, name = %repo.name, "Repository initialized");
                Ok(Response::new(InitRepositoryResponse {
                    created: true,
                    path,
                }))
            }
            Err(e) => {
                error!(error = %e, "Failed to initialize repository");
                Err(Status::internal(e.to_string()))
            }
        }
    }

    #[instrument(skip(self))]
    async fn delete_repository(
        &self,
        request: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self.repo_service.delete(&repo.owner, &repo.name) {
            Ok(deleted) => Ok(Response::new(DeleteRepositoryResponse { deleted })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn repository_exists(
        &self,
        request: Request<RepositoryExistsRequest>,
    ) -> Result<Response<RepositoryExistsResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let exists = self.repo_service.exists(&repo.owner, &repo.name);
        Ok(Response::new(RepositoryExistsResponse { exists }))
    }

    #[instrument(skip(self))]
    async fn rename_repository(
        &self,
        request: Request<RenameRepositoryRequest>,
    ) -> Result<Response<RenameRepositoryResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        // An empty new owner keeps the current one (a plain rename)
        let new_owner = if req.new_owner.is_empty() {
            repo.owner.as_str()
        } else {
            req.new_owner.as_str()
        };
        crate::git::check_repository(new_owner, &req.new_name).map_err(|e| path_status(&e))?;
        // An id names one repository for good, so nothing is renamed to or from one
        if repo.owner == ID_OWNER || new_owner == ID_OWNER {
            return Err(Status::invalid_argument("invalid owner"));
        }
        let _moving = self
            .storage_locks
            .moving(
                (&repo.owner, &repo.name),
                (new_owner, &req.new_name),
                self.move_wait,
            )
            .await
            .ok_or_else(|| Status::aborted("the repository is in use, try again"))?;
        match self
            .repo_service
            .relocate(&repo.owner, &repo.name, new_owner, &req.new_name)
        {
            Ok(renamed) => Ok(Response::new(RenameRepositoryResponse { renamed })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn move_repository_storage(
        &self,
        request: Request<MoveRepositoryStorageRequest>,
    ) -> Result<Response<MoveRepositoryStorageResponse>, Status> {
        let req = request.into_inner();
        let from = req
            .from
            .ok_or_else(|| Status::invalid_argument("from required"))
            .and_then(checked_repository)?;
        let to = req
            .to
            .ok_or_else(|| Status::invalid_argument("to required"))
            .and_then(checked_repository)?;
        let from = (from.owner.as_str(), from.name.as_str());
        let to = (to.owner.as_str(), to.name.as_str());

        let answer = |outcome: MoveRepositoryStorageOutcome| {
            Ok(Response::new(MoveRepositoryStorageResponse {
                outcome: outcome as i32,
            }))
        };
        // A dry run changes nothing, so it holds nobody up
        let _moving = if req.dry_run {
            None
        } else {
            let Some(moving) = self.storage_locks.moving(from, to, self.move_wait).await else {
                return answer(MoveRepositoryStorageOutcome::Busy);
            };
            Some(moving)
        };

        let outcome = self
            .repo_service
            .move_storage(from, to, req.dry_run)
            .map_err(|e| git_error_status(&e))?;
        answer(match outcome {
            MoveOutcome::Moved => MoveRepositoryStorageOutcome::Moved,
            MoveOutcome::AlreadyMoved => MoveRepositoryStorageOutcome::AlreadyMoved,
            MoveOutcome::SourceMissing => MoveRepositoryStorageOutcome::SourceMissing,
            MoveOutcome::BothExist => MoveRepositoryStorageOutcome::BothExist,
            MoveOutcome::Busy => MoveRepositoryStorageOutcome::Busy,
        })
    }

    #[instrument(skip(self))]
    async fn get_repository_info(
        &self,
        request: Request<GetRepositoryInfoRequest>,
    ) -> Result<Response<RepositoryInfo>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self.repo_service.get_info(&repo.owner, &repo.name) {
            Ok(info) => Ok(Response::new(RepositoryInfo {
                repository: Some(RepositoryPath {
                    owner: info.owner,
                    name: info.name,
                }),
                default_branch: info.default_branch,
                size_bytes: info.size_bytes,
                commit_count: info.commit_count,
                branch_count: info.branch_count,
                tag_count: info.tag_count,
                head_oid: info.head_oid.unwrap_or_default(),
            })),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn get_repository_size(
        &self,
        request: Request<GetRepositorySizeRequest>,
    ) -> Result<Response<GetRepositorySizeResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let size_bytes = self
            .repo_service
            .size(&repo.owner, &repo.name)
            .map_err(|e| git_error_status(&e))?;

        Ok(Response::new(GetRepositorySizeResponse { size_bytes }))
    }

    // The request carries the remote URL, which may embed credentials, so it is
    // never recorded on the span
    #[instrument(skip(self, request))]
    async fn clone_repository(
        &self,
        request: Request<CloneRepositoryRequest>,
    ) -> Result<Response<CloneRepositoryResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        // Only a remote whose host resolves to public addresses, pinned to the
        // vetted address with redirects and proxies off, so no caller can use
        // a clone to reach an internal host
        let remote = crate::git::remote::vet_clone_url(&req.url)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        clone_repository(
            &repo_path,
            &remote.url,
            &CloneOptions {
                depth: req.depth,
                single_branch: req.single_branch,
                branch: &req.r#ref,
                allowed_protocols: "http:https",
                git_config: &remote.git_config,
                stored_url: Some(&remote.stored_url),
                timeout: CLONE_TIMEOUT,
            },
        )
        .await?;

        info!(owner = %repo.owner, name = %repo.name, "Repository cloned");
        Ok(Response::new(CloneRepositoryResponse { cloned: true }))
    }

    // ========================================================================
    // Reference Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn list_refs(
        &self,
        request: Request<ListRefsRequest>,
    ) -> Result<Response<ListRefsResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let filter_type = match req.filter_type {
            1 => Some(InternalRefType::Branch),
            2 => Some(InternalRefType::Tag),
            3 => Some(InternalRefType::Remote),
            _ => None,
        };

        let pattern = if req.pattern.is_empty() {
            None
        } else {
            Some(req.pattern.as_str())
        };

        match self
            .ref_service
            .list_refs(&repo.owner, &repo.name, filter_type, pattern)
        {
            Ok(refs) => {
                let proto_refs: Vec<Ref> = refs
                    .into_iter()
                    .map(|r| Ref {
                        name: r.name,
                        short_name: r.short_name,
                        oid: r.oid,
                        r#type: match r.ref_type {
                            InternalRefType::Branch => RefType::Branch as i32,
                            InternalRefType::Tag => RefType::Tag as i32,
                            InternalRefType::Remote => RefType::Remote as i32,
                        },
                        is_default: r.is_default,
                    })
                    .collect();

                Ok(Response::new(ListRefsResponse { refs: proto_refs }))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn resolve_ref(
        &self,
        request: Request<ResolveRefRequest>,
    ) -> Result<Response<ResolveRefResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self
            .ref_service
            .resolve_ref(&repo.owner, &repo.name, &req.r#ref)
        {
            Ok((oid, resolved_ref)) => Ok(Response::new(ResolveRefResponse { oid, resolved_ref })),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn create_branch(
        &self,
        request: Request<CreateBranchRequest>,
    ) -> Result<Response<CreateBranchResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self
            .ref_service
            .create_branch(&repo.owner, &repo.name, &req.name, &req.start_point)
        {
            Ok(ref_info) => Ok(Response::new(CreateBranchResponse {
                branch: Some(Ref {
                    name: ref_info.name,
                    short_name: ref_info.short_name,
                    oid: ref_info.oid,
                    r#type: RefType::Branch as i32,
                    is_default: ref_info.is_default,
                }),
            })),
            Err(e) => Err(ref_error_status(&e)),
        }
    }

    #[instrument(skip(self))]
    async fn delete_branch(
        &self,
        request: Request<DeleteBranchRequest>,
    ) -> Result<Response<DeleteBranchResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self
            .ref_service
            .delete_branch(&repo.owner, &repo.name, &req.name, req.force)
        {
            Ok(deleted) => Ok(Response::new(DeleteBranchResponse { deleted })),
            Err(e) => Err(ref_error_status(&e)),
        }
    }

    #[instrument(skip(self))]
    async fn set_default_branch(
        &self,
        request: Request<SetDefaultBranchRequest>,
    ) -> Result<Response<SetDefaultBranchResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self
            .ref_service
            .set_default_branch(&repo.owner, &repo.name, &req.branch)
        {
            Ok(()) => Ok(Response::new(SetDefaultBranchResponse { success: true })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn create_tag(
        &self,
        request: Request<CreateTagRequest>,
    ) -> Result<Response<CreateTagResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        // Convert protobuf signature to internal type if provided
        let tagger = req.tagger.as_ref().map(|t| crate::git::refs::GitSignature {
            name: t.name.clone(),
            email: t.email.clone(),
            timestamp: t.timestamp,
            offset_minutes: t.offset_minutes,
        });

        match self.ref_service.create_tag(
            &repo.owner,
            &repo.name,
            &req.name,
            &req.target,
            req.message.as_deref(),
            tagger.as_ref(),
        ) {
            Ok(ref_info) => Ok(Response::new(CreateTagResponse {
                tag: Some(Ref {
                    name: ref_info.name,
                    short_name: ref_info.short_name,
                    oid: ref_info.oid,
                    r#type: RefType::Tag as i32,
                    is_default: false,
                }),
            })),
            Err(e) => Err(ref_error_status(&e)),
        }
    }

    #[instrument(skip(self))]
    async fn delete_tag(
        &self,
        request: Request<DeleteTagRequest>,
    ) -> Result<Response<DeleteTagResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self
            .ref_service
            .delete_tag(&repo.owner, &repo.name, &req.name)
        {
            Ok(deleted) => Ok(Response::new(DeleteTagResponse { deleted })),
            Err(e) => Err(ref_error_status(&e)),
        }
    }

    #[instrument(skip(self))]
    async fn record_merge_intent(
        &self,
        request: Request<RecordMergeIntentRequest>,
    ) -> Result<Response<RecordMergeIntentResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        let recorded = record_merge_intent(&repo_path, &req.change_id, &req.oid).await?;

        Ok(Response::new(RecordMergeIntentResponse { recorded }))
    }

    #[instrument(skip_all)]
    async fn commit_files(
        &self,
        request: Request<CommitFilesRequest>,
    ) -> Result<Response<CommitFilesResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let author = req
            .author
            .ok_or_else(|| Status::invalid_argument("author required"))?;

        let files = req
            .files
            .into_iter()
            .map(|file| {
                let change = match file.change {
                    Some(commit_file_change::Change::Content(content)) => {
                        FileChange::Write(content)
                    }
                    Some(commit_file_change::Change::Delete(true)) => FileChange::Delete,
                    Some(commit_file_change::Change::Delete(false)) | None => {
                        return Err(Status::invalid_argument(format!(
                            "{} needs content or delete",
                            file.path
                        )));
                    }
                };
                Ok(FileEdit {
                    path: file.path,
                    change,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;

        let input = CommitFilesInput {
            branch: req.branch,
            parent_oid: req.parent_oid,
            expected_ref_oid: req.expected_ref_oid,
            message: req.message,
            author: GitActor {
                name: author.name,
                email: author.email,
                timestamp: author.timestamp,
                offset_minutes: author.offset_minutes,
            },
            files,
        };

        // A bounded number of commits at once, and one at a time per repository
        let _slot =
            self.commit_slots.clone().try_acquire_owned().map_err(|_| {
                Status::resource_exhausted("too many commits in progress, try again")
            })?;
        let repo_lock = {
            let mut locks = self
                .commit_locks
                .lock()
                .map_err(|_| Status::internal("commit lock poisoned"))?;
            locks
                .entry(format!("{}/{}", repo.owner, repo.name))
                .or_default()
                .clone()
        };
        let _repo_guard = repo_lock.lock_owned().await;

        let in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        // Hashing and writing blobs blocks: keep it off the async workers
        let config = self.config.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            // Released when the commit ends, also after the caller has gone
            let _in_use = in_use;
            let repo = open_repo_by_name(&config, &repo.owner, &repo.name)?;
            commit_files(&repo, &input)
        })
        .await
        .map_err(|e| Status::internal(format!("commit task failed: {e}")))?
        .map_err(|e| commit_files_error_status(&e))?;

        Ok(Response::new(CommitFilesResponse {
            commit_oid: outcome.commit_oid().to_string(),
            status: outcome.status().to_string(),
        }))
    }

    // ========================================================================
    // Commit Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn get_merge_base(
        &self,
        request: Request<GetMergeBaseRequest>,
    ) -> Result<Response<GetMergeBaseResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        let base = merge_base(&repo_path, &req.ref_a, &req.ref_b).await?;

        Ok(Response::new(GetMergeBaseResponse {
            found: base.is_some(),
            oid: base.unwrap_or_default(),
        }))
    }

    #[instrument(skip(self))]
    async fn get_commit(
        &self,
        request: Request<GetCommitRequest>,
    ) -> Result<Response<Commit>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self
            .commit_service
            .get_commit(&repo.owner, &repo.name, &req.oid)
        {
            Ok(commit) => Ok(Response::new(commit_to_proto(commit))),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    type GetCommitLogStream = StreamResult<Commit>;

    #[instrument(skip(self))]
    async fn get_commit_log(
        &self,
        request: Request<GetCommitLogRequest>,
    ) -> Result<Response<Self::GetCommitLogStream>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let limit = if req.limit == 0 {
            None
        } else {
            Some(req.limit)
        };
        let skip = if req.skip == 0 { None } else { Some(req.skip) };
        let path_filter = req.path.as_deref();

        match self.commit_service.get_log(
            &repo.owner,
            &repo.name,
            &req.start_ref,
            limit,
            skip,
            path_filter,
        ) {
            Ok(commits) => {
                let (tx, rx) = mpsc::channel(32);

                tokio::spawn(async move {
                    for commit in commits {
                        if tx.send(Ok(commit_to_proto(commit))).await.is_err() {
                            break;
                        }
                    }
                });

                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    type GetCommitAncestorsStream = StreamResult<Commit>;

    #[instrument(skip(self))]
    async fn get_commit_ancestors(
        &self,
        request: Request<GetCommitAncestorsRequest>,
    ) -> Result<Response<Self::GetCommitAncestorsStream>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let limit = if req.limit == 0 {
            None
        } else {
            Some(req.limit)
        };

        match self
            .commit_service
            .get_ancestors(&repo.owner, &repo.name, &req.oid, limit)
        {
            Ok(commits) => {
                let (tx, rx) = mpsc::channel(32);

                tokio::spawn(async move {
                    for commit in commits {
                        if tx.send(Ok(commit_to_proto(commit))).await.is_err() {
                            break;
                        }
                    }
                });

                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    // ========================================================================
    // Tree & Blob Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn get_tree(
        &self,
        request: Request<GetTreeRequest>,
    ) -> Result<Response<GetTreeResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let path = if req.path.is_empty() {
            None
        } else {
            Some(req.path.as_str())
        };

        let entries = if req.recursive {
            self.tree_service.get_tree_recursive(
                &repo.owner,
                &repo.name,
                &req.r#ref,
                path,
                Some(10),
            )
        } else {
            self.tree_service
                .get_tree(&repo.owner, &repo.name, &req.r#ref, path)
        };

        match entries {
            Ok(entries) => {
                let proto_entries: Vec<TreeEntry> = entries
                    .into_iter()
                    .map(|e| TreeEntry {
                        name: e.name,
                        oid: e.oid,
                        mode: entry_mode_to_proto(e.mode),
                        r#type: entry_type_to_proto(e.entry_type),
                        size: e.size,
                    })
                    .collect();

                Ok(Response::new(GetTreeResponse {
                    tree_oid: String::new(), // TODO: return actual tree oid
                    entries: proto_entries,
                }))
            }
            // A path missing at this ref is NOT_FOUND, so a caller reading one
            // side of a diff can tell an absent file from a failed read
            Err(e) => Err(git_error_status(&e)),
        }
    }

    type GetBlobStream = StreamResult<BlobChunk>;

    #[instrument(skip(self))]
    async fn get_blob(
        &self,
        request: Request<GetBlobRequest>,
    ) -> Result<Response<Self::GetBlobStream>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self
            .tree_service
            .get_blob(&repo.owner, &repo.name, &req.oid)
        {
            Ok(data) => {
                let (tx, rx) = mpsc::channel(32);

                tokio::spawn(async move {
                    const CHUNK_SIZE: usize = 64 * 1024; // 64KB chunks
                    let chunks = data.chunks(CHUNK_SIZE);
                    let total_chunks = chunks.len();

                    for (i, chunk) in chunks.enumerate() {
                        let is_last = i == total_chunks - 1;
                        if tx
                            .send(Ok(BlobChunk {
                                data: chunk.to_vec(),
                                is_last,
                            }))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });

                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            Err(e) => Err(git_error_status(&e)),
        }
    }

    #[instrument(skip(self))]
    async fn get_blob_info(
        &self,
        request: Request<GetBlobInfoRequest>,
    ) -> Result<Response<BlobInfo>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        // First resolve path to blob oid
        let blob_data = self
            .tree_service
            .get_blob_by_path(&repo.owner, &repo.name, &req.r#ref, &req.path)
            .map_err(|e| Status::not_found(e.to_string()))?;

        // Check if binary
        let is_binary = blob_data.get(..8192).is_some_and(|d| d.contains(&0));

        Ok(Response::new(BlobInfo {
            oid: String::new(), // Would need to compute or retrieve
            size: blob_data.len() as u64,
            is_binary,
            mime_type: None,
        }))
    }

    // ========================================================================
    // Diff Operations
    // ========================================================================

    type GetDiffStream = StreamResult<DiffEntry>;

    #[instrument(skip(self))]
    async fn get_diff(
        &self,
        request: Request<GetDiffRequest>,
    ) -> Result<Response<Self::GetDiffStream>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self.diff_service.diff_commits(
            &repo.owner,
            &repo.name,
            &req.base_ref,
            &req.head_ref,
            req.path.as_deref(),
            Some(3),
        ) {
            Ok(diff) => {
                let (tx, rx) = mpsc::channel(32);

                tokio::spawn(async move {
                    for file in diff.files {
                        let additions: u32 = file
                            .hunks
                            .iter()
                            .flat_map(|h| &h.lines)
                            .filter(|l| l.line_type == crate::git::diff::LineType::Addition)
                            .count() as u32;

                        let deletions: u32 = file
                            .hunks
                            .iter()
                            .flat_map(|h| &h.lines)
                            .filter(|l| l.line_type == crate::git::diff::LineType::Deletion)
                            .count() as u32;

                        let entry = DiffEntry {
                            path: file.path,
                            status: file_status_to_proto(file.status),
                            old_path: file.old_path,
                            old_oid: file.old_oid.unwrap_or_default(),
                            new_oid: file.new_oid.unwrap_or_default(),
                            additions,
                            deletions,
                            is_binary: file.is_binary,
                        };

                        if tx.send(Ok(entry)).await.is_err() {
                            break;
                        }
                    }
                });

                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn get_file_diff(
        &self,
        request: Request<GetFileDiffRequest>,
    ) -> Result<Response<FileDiff>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        let context = if req.context_lines == 0 {
            3
        } else {
            req.context_lines
        };

        match self.diff_service.diff_commits(
            &repo.owner,
            &repo.name,
            &req.base_ref,
            &req.head_ref,
            Some(&req.path),
            Some(context),
        ) {
            Ok(diff) => {
                let file = diff
                    .files
                    .into_iter()
                    .find(|f| f.path == req.path)
                    .ok_or_else(|| Status::not_found("File not in diff"))?;

                let proto_hunks: Vec<crate::proto::DiffHunk> = file
                    .hunks
                    .into_iter()
                    .map(|h| crate::proto::DiffHunk {
                        old_start: h.old_start as i32,
                        old_lines: h.old_lines as i32,
                        new_start: h.new_start as i32,
                        new_lines: h.new_lines as i32,
                        header: h.header,
                        lines: h
                            .lines
                            .into_iter()
                            .map(|l| crate::proto::DiffLine {
                                r#type: line_type_to_proto(l.line_type),
                                content: l.content,
                                old_line_number: l.old_line_no.map(|n| n as i32),
                                new_line_number: l.new_line_no.map(|n| n as i32),
                            })
                            .collect(),
                    })
                    .collect();

                Ok(Response::new(FileDiff {
                    path: file.path,
                    status: file_status_to_proto(file.status),
                    hunks: proto_hunks,
                    is_binary: file.is_binary,
                }))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    // ========================================================================
    // Advanced Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn merge_change(
        &self,
        request: Request<MergeChangeRequest>,
    ) -> Result<Response<MergeChangeResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        // Landing is always fast-forward only; fast_forward_only is accepted
        // for wire compatibility and changes nothing
        let (sha, mode) = merge_change(&repo_path, &req.commit_oid, &req.target_branch).await?;

        Ok(Response::new(MergeChangeResponse { sha, mode }))
    }

    #[instrument(skip(self))]
    async fn merge(
        &self,
        request: Request<MergeRequest>,
    ) -> Result<Response<MergeResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        let author = req.author.map_or_else(
            || crate::git::commits::GitActor {
                name: "arbor-git".to_string(),
                email: "git@arbor.dev".to_string(),
                timestamp: chrono::Utc::now().timestamp(),
                offset_minutes: 0,
            },
            |a| crate::git::commits::GitActor {
                name: a.name,
                email: a.email,
                timestamp: a.timestamp,
                offset_minutes: a.offset_minutes,
            },
        );

        match self.ops_service.merge(
            &repo.owner,
            &repo.name,
            &req.base_ref,
            &req.head_ref,
            &author,
            req.commit_message.as_deref(),
            true, // allow fast-forward
        ) {
            Ok(result) => {
                let conflicts: Vec<crate::proto::ConflictInfo> = result
                    .conflicts
                    .into_iter()
                    .map(|c| crate::proto::ConflictInfo {
                        path: c.path,
                        base_oid: c.ancestor_oid.unwrap_or_default(),
                        ours_oid: c.ours_oid.unwrap_or_default(),
                        theirs_oid: c.theirs_oid.unwrap_or_default(),
                    })
                    .collect();

                Ok(Response::new(MergeResponse {
                    success: result.status == crate::git::operations::MergeStatus::Success
                        || result.status == crate::git::operations::MergeStatus::FastForward
                        || result.status == crate::git::operations::MergeStatus::AlreadyUpToDate,
                    merge_commit_oid: result.commit_oid,
                    conflicts,
                }))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn rebase(
        &self,
        request: Request<RebaseRequest>,
    ) -> Result<Response<RebaseResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        match self
            .ops_service
            .rebase(&repo.owner, &repo.name, &req.branch, &req.onto, None)
        {
            Ok(result) => {
                let conflicts: Vec<crate::proto::ConflictInfo> = result
                    .conflicts
                    .into_iter()
                    .map(|c| crate::proto::ConflictInfo {
                        path: c.path,
                        base_oid: c.ancestor_oid.unwrap_or_default(),
                        ours_oid: c.ours_oid.unwrap_or_default(),
                        theirs_oid: c.theirs_oid.unwrap_or_default(),
                    })
                    .collect();

                Ok(Response::new(RebaseResponse {
                    success: result.status == crate::git::operations::RebaseStatus::Success
                        || result.status == crate::git::operations::RebaseStatus::NothingToRebase,
                    rewritten_commits: result.rebased_commits,
                    conflicts,
                }))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    #[instrument(skip(self))]
    async fn cherry_pick(
        &self,
        request: Request<CherryPickRequest>,
    ) -> Result<Response<CherryPickResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;
        let _in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        let mut new_commits = Vec::new();
        let mut all_conflicts = Vec::new();
        let mut success = true;

        for commit_oid in &req.commit_oids {
            match self.ops_service.cherry_pick(
                &repo.owner,
                &repo.name,
                commit_oid,
                &req.target_branch,
                None,
            ) {
                Ok(result) => {
                    if let Some(oid) = result.commit_oid {
                        new_commits.push(oid);
                    }
                    if result.status == crate::git::operations::CherryPickStatus::Conflict {
                        success = false;
                        for c in result.conflicts {
                            all_conflicts.push(crate::proto::ConflictInfo {
                                path: c.path,
                                base_oid: c.ancestor_oid.unwrap_or_default(),
                                ours_oid: c.ours_oid.unwrap_or_default(),
                                theirs_oid: c.theirs_oid.unwrap_or_default(),
                            });
                        }
                        break;
                    }
                }
                Err(e) => {
                    return Err(Status::internal(e.to_string()));
                }
            }
        }

        Ok(Response::new(CherryPickResponse {
            success,
            new_commit_oids: new_commits,
            conflicts: all_conflicts,
        }))
    }

    // ========================================================================
    // Pack Protocol
    // ========================================================================

    #[instrument(skip(self, request))]
    async fn advertise_refs(
        &self,
        request: Request<AdvertiseRefsRequest>,
    ) -> Result<Response<AdvertiseRefsResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("missing repository"))
            .and_then(checked_repository)?;
        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        let data = run_advertise_refs(&repo_path, &req.service).await?;
        Ok(Response::new(AdvertiseRefsResponse { data }))
    }

    type UploadPackStream = StreamResult<UploadPackResponse>;

    #[instrument(skip(self, request))]
    async fn upload_pack(
        &self,
        request: Request<Streaming<UploadPackRequest>>,
    ) -> Result<Response<Self::UploadPackStream>, Status> {
        use crate::proto::upload_pack_request::Request as Req;

        let mut stream = request.into_inner();

        // The first message carries the repository to serve
        let init = stream
            .message()
            .await?
            .and_then(|m| m.request)
            .ok_or_else(|| Status::invalid_argument("missing init message"))?;
        let repo = match init {
            Req::Init(init) => init
                .repository
                .ok_or_else(|| Status::invalid_argument("missing repository"))
                .and_then(checked_repository)?,
            Req::Data(_) => {
                return Err(Status::invalid_argument("first message must be init"));
            }
        };
        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;

        // Feed subsequent request chunks to git's stdin
        let (stdin_tx, stdin_rx) = mpsc::channel::<Vec<u8>>(16);
        tokio::spawn(async move {
            while let Ok(Some(msg)) = stream.message().await {
                let Some(Req::Data(bytes)) = msg.request else {
                    continue;
                };
                if stdin_tx.send(bytes).await.is_err() {
                    break;
                }
            }
        });

        let out_rx = run_git_pack(
            "upload-pack",
            &repo_path,
            stdin_rx,
            Some(self.storage_locks.in_use(&repo.owner, &repo.name).await),
        )?;
        let out =
            ReceiverStream::new(out_rx).map(|chunk| chunk.map(|data| UploadPackResponse { data }));
        Ok(Response::new(Box::pin(out)))
    }

    type ReceivePackStream = StreamResult<ReceivePackResponse>;

    #[instrument(skip(self, request))]
    async fn receive_pack(
        &self,
        request: Request<Streaming<ReceivePackRequest>>,
    ) -> Result<Response<Self::ReceivePackStream>, Status> {
        use crate::proto::receive_pack_request::Request as Req;

        let mut stream = request.into_inner();

        let init = stream
            .message()
            .await?
            .and_then(|m| m.request)
            .ok_or_else(|| Status::invalid_argument("missing init message"))?;
        let init = match init {
            Req::Init(init) => init,
            Req::Data(_) => {
                return Err(Status::invalid_argument("first message must be init"));
            }
        };
        let repo = init
            .repository
            .ok_or_else(|| Status::invalid_argument("missing repository"))
            .and_then(checked_repository)?;
        let repo_path = self
            .config
            .repo_path(&repo.owner, &repo.name)
            .map_err(|e| path_status(&e))?;
        let in_use = self.storage_locks.in_use(&repo.owner, &repo.name).await;

        // A `*_confined` dimension carries its patterns; leave the other unconfined
        let ref_patterns = init.ref_confined.then_some(init.ref_patterns);
        let path_patterns = init.path_confined.then_some(init.path_patterns);
        let protected_ref_patterns = init.protected_ref_patterns;
        // The hook runs whenever there is anything for it to enforce: a confined
        // token, or a repository with protected branches (which applies to every
        // pusher, not just confined tokens)
        let enforce = init.ref_confined || init.path_confined || !protected_ref_patterns.is_empty();

        let (stdin_tx, stdin_rx) = mpsc::channel::<Vec<u8>>(16);
        tokio::spawn(async move {
            while let Ok(Some(msg)) = stream.message().await {
                let Some(Req::Data(bytes)) = msg.request else {
                    continue;
                };
                if stdin_tx.send(bytes).await.is_err() {
                    break;
                }
            }
        });

        let out_rx = if enforce {
            // Enforce the token's ref/path bounds and the repository's branch
            // protection against the actual pushed objects via the pre-receive
            // boundary hook (see git::hook)
            let hooks_dir = self
                .config
                .ensure_pre_receive_hook()
                .map_err(|e| Status::internal(format!("failed to install hook: {e}")))?;
            let bin = std::env::current_exe()
                .map_err(|e| Status::internal(format!("cannot locate binary: {e}")))?;
            run_enforced_receive_pack(
                &repo_path,
                &hooks_dir,
                &bin,
                ref_patterns,
                path_patterns,
                &protected_ref_patterns,
                stdin_rx,
                Some(in_use),
            )?
        } else {
            run_git_pack("receive-pack", &repo_path, stdin_rx, Some(in_use))?
        };
        let out =
            ReceiverStream::new(out_rx).map(|chunk| chunk.map(|data| ReceivePackResponse { data }));
        Ok(Response::new(Box::pin(out)))
    }

    // ========================================================================
    // Batch Operations
    // ========================================================================

    #[instrument(skip(self))]
    async fn check_objects_exist(
        &self,
        request: Request<CheckObjectsExistRequest>,
    ) -> Result<Response<CheckObjectsExistResponse>, Status> {
        let req = request.into_inner();
        let repo = req
            .repository
            .ok_or_else(|| Status::invalid_argument("repository required"))
            .and_then(checked_repository)?;

        match self
            .ops_service
            .check_objects_exist(&repo.owner, &repo.name, &req.oids)
        {
            Ok(results) => {
                let exists: std::collections::HashMap<String, bool> = results.into_iter().collect();
                Ok(Response::new(CheckObjectsExistResponse { exists }))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

fn commit_to_proto(commit: crate::git::commits::CommitInfo) -> Commit {
    Commit {
        oid: commit.oid,
        message: commit.message,
        author: Some(GitSignature {
            name: commit.author.name,
            email: commit.author.email,
            timestamp: commit.author.timestamp,
            offset_minutes: commit.author.offset_minutes,
        }),
        committer: Some(GitSignature {
            name: commit.committer.name,
            email: commit.committer.email,
            timestamp: commit.committer.timestamp,
            offset_minutes: commit.committer.offset_minutes,
        }),
        parent_oids: commit.parent_oids,
        tree_oid: commit.tree_oid,
    }
}

const fn entry_mode_to_proto(mode: u32) -> i32 {
    match mode {
        0o10_0644 => TreeEntryMode::File as i32,
        0o10_0755 => TreeEntryMode::Executable as i32,
        0o12_0000 => TreeEntryMode::Symlink as i32,
        0o04_0000 => TreeEntryMode::Tree as i32,
        0o16_0000 => TreeEntryMode::Submodule as i32,
        _ => TreeEntryMode::Unspecified as i32,
    }
}

const fn entry_type_to_proto(entry_type: crate::git::trees::EntryType) -> i32 {
    match entry_type {
        crate::git::trees::EntryType::Blob | crate::git::trees::EntryType::Link => {
            TreeEntryType::Blob as i32 // Symlinks are blob-like
        }
        crate::git::trees::EntryType::Tree => TreeEntryType::Tree as i32,
        crate::git::trees::EntryType::Commit => TreeEntryType::Commit as i32,
    }
}

const fn file_status_to_proto(status: crate::git::diff::FileStatus) -> i32 {
    match status {
        crate::git::diff::FileStatus::Added => DiffStatus::Added as i32,
        crate::git::diff::FileStatus::Deleted => DiffStatus::Deleted as i32,
        crate::git::diff::FileStatus::Modified => DiffStatus::Modified as i32,
        crate::git::diff::FileStatus::Renamed => DiffStatus::Renamed as i32,
        crate::git::diff::FileStatus::Copied => DiffStatus::Copied as i32,
        crate::git::diff::FileStatus::TypeChanged => DiffStatus::TypeChanged as i32,
    }
}

const fn line_type_to_proto(line_type: crate::git::diff::LineType) -> i32 {
    match line_type {
        crate::git::diff::LineType::Context => DiffLineType::Context as i32,
        crate::git::diff::LineType::Addition => DiffLineType::Addition as i32,
        crate::git::diff::LineType::Deletion => DiffLineType::Deletion as i32,
    }
}

#[cfg(test)]
mod pack_tests {
    use super::*;
    use std::process::Command as StdCommand;
    use tempfile::tempdir;

    /// A git pkt-line: a 4-hex length prefix (counting itself) then the payload.
    fn pkt_line(s: &str) -> Vec<u8> {
        let mut v = format!("{:04x}", s.len() + 4).into_bytes();
        v.extend_from_slice(s.as_bytes());
        v
    }

    fn git(args: &[&str], cwd: &std::path::Path) {
        let status = StdCommand::new("git")
            // A git hook exports its repository's GIT_* variables; ignore them
            .env_remove("GIT_DIR")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_WORK_TREE")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    #[tokio::test]
    async fn upload_pack_serves_a_real_fetch() {
        let storage = tempdir().unwrap();
        let config = StorageConfig {
            base_path: storage.path().to_path_buf(),
            ..Default::default()
        };
        RepositoryService::new(config.clone())
            .init("owner", "repo", Some("main"))
            .unwrap();
        let bare = config.repo_path("owner", "repo").unwrap();

        // Create a commit in a work tree and push it into the bare repository
        let work = tempdir().unwrap();
        git(&["init", "-q", "-b", "main", "."], work.path());
        std::fs::write(work.path().join("f.txt"), "hi").unwrap();
        git(&["add", "."], work.path());
        git(&["commit", "-q", "-m", "c"], work.path());
        git(
            &["push", "-q", bare.to_str().unwrap(), "main:main"],
            work.path(),
        );

        let out = StdCommand::new("git")
            // A git hook exports its repository's GIT_* variables; ignore them
            .env_remove("GIT_DIR")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_WORK_TREE")
            .args([
                "--git-dir",
                bare.to_str().unwrap(),
                "rev-parse",
                "refs/heads/main",
            ])
            .output()
            .unwrap();
        let oid = String::from_utf8(out.stdout).unwrap().trim().to_string();

        // A v2 fetch (the pack process runs under version=2): command, delimiter,
        // then want/done, then flush. The packfile arrives in side-band, so PACK
        // is embedded in the streamed response.
        let mut req = pkt_line("command=fetch\n");
        req.extend(pkt_line("object-format=sha1\n"));
        req.extend_from_slice(b"0001");
        req.extend(pkt_line(&format!("want {oid}\n")));
        req.extend(pkt_line("done\n"));
        req.extend_from_slice(b"0000");

        let (tx, rx) = mpsc::channel(4);
        tx.send(req).await.unwrap();
        drop(tx);

        let mut out_rx = run_git_pack("upload-pack", &bare, rx, None).unwrap();
        let mut response = Vec::new();
        while let Some(chunk) = out_rx.recv().await {
            response.extend(chunk.expect("chunk"));
        }

        assert!(
            response.windows(4).any(|w| w == b"PACK"),
            "upload-pack response should contain a packfile"
        );
    }

    #[tokio::test]
    async fn a_repository_stays_in_use_until_git_exits_not_until_the_caller_leaves() {
        let dir = tempdir().unwrap();
        let done = dir.path().join("done");
        // Stands in for git: it still has work to do after its output is refused
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c")
            .arg("trap '' PIPE; while echo output; do :; done 2>/dev/null; sleep 0.3; touch \"$1\"")
            .arg("sh")
            .arg(&done);
        let locks = StorageLocks::default();
        let (_tx, stdin_rx) = mpsc::channel(1);
        let mut out_rx = spawn_and_stream(
            cmd,
            "receive-pack",
            stdin_rx,
            Some(locks.in_use("alice", "site").await),
        )
        .unwrap();
        out_rx.recv().await.unwrap().unwrap();
        drop(out_rx);

        assert!(
            locks
                .moving(("alice", "site"), ("alice", "other"), MOVE_WAIT)
                .await
                .is_some()
        );
        assert!(done.exists(), "the process was still running");
    }

    #[tokio::test]
    async fn upload_pack_rejects_a_missing_repository() {
        let storage = tempdir().unwrap();
        let (_tx, rx) = mpsc::channel(1);
        let result = run_git_pack("upload-pack", &storage.path().join("nope.git"), rx, None);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn upload_pack_speaks_protocol_v2() {
        // A real git client negotiates v2 off the (v2) advertisement and then
        // sends `command=ls-refs`; the pack process must run under version=2 or it
        // rejects that with "expected to get object ID, not 'command=ls-refs'".
        let storage = tempdir().unwrap();
        let config = StorageConfig {
            base_path: storage.path().to_path_buf(),
            ..Default::default()
        };
        RepositoryService::new(config.clone())
            .init("owner", "repo", Some("main"))
            .unwrap();
        let bare = config.repo_path("owner", "repo").unwrap();

        let work = tempdir().unwrap();
        git(&["init", "-q", "-b", "main", "."], work.path());
        std::fs::write(work.path().join("f.txt"), "hi").unwrap();
        git(&["add", "."], work.path());
        git(&["commit", "-q", "-m", "c"], work.path());
        git(
            &["push", "-q", bare.to_str().unwrap(), "main:main"],
            work.path(),
        );

        // v2 ls-refs: command, delimiter (0001), flush (0000)
        let mut req = pkt_line("command=ls-refs\n");
        req.extend_from_slice(b"0001");
        req.extend_from_slice(b"0000");

        let (tx, rx) = mpsc::channel(4);
        tx.send(req).await.unwrap();
        drop(tx);

        let mut out_rx = run_git_pack("upload-pack", &bare, rx, None).unwrap();
        let mut response = Vec::new();
        while let Some(chunk) = out_rx.recv().await {
            // a protocol error surfaces as an Err chunk here (fails the test)
            response.extend(chunk.expect("v2 ls-refs must not protocol-error"));
        }

        let text = String::from_utf8_lossy(&response);
        assert!(
            text.contains("refs/heads/main"),
            "v2 ls-refs should list main: {text}"
        );
    }

    #[tokio::test]
    async fn advertise_refs_advertises_the_repositorys_refs() {
        let storage = tempdir().unwrap();
        let config = StorageConfig {
            base_path: storage.path().to_path_buf(),
            ..Default::default()
        };
        RepositoryService::new(config.clone())
            .init("owner", "repo", Some("main"))
            .unwrap();
        let bare = config.repo_path("owner", "repo").unwrap();

        // Seed a commit so there is a ref to advertise
        let work = tempdir().unwrap();
        git(&["init", "-q", "-b", "main", "."], work.path());
        std::fs::write(work.path().join("f.txt"), "hi").unwrap();
        git(&["add", "."], work.path());
        git(&["commit", "-q", "-m", "c"], work.path());
        git(
            &["push", "-q", bare.to_str().unwrap(), "main:main"],
            work.path(),
        );

        // receive-pack has no protocol v2, so its advertisement lists refs inline:
        // the branch name proves the pipe carried a real advertisement
        let recv = run_advertise_refs(&bare, "receive-pack").await.unwrap();
        let recv = String::from_utf8_lossy(&recv);
        assert!(
            recv.contains("refs/heads/main"),
            "receive-pack advertisement should list main: {recv}"
        );

        // upload-pack advertises under protocol v2 (capabilities, not inline refs);
        // a non-empty body is a valid advertisement the client can negotiate against
        let up = run_advertise_refs(&bare, "upload-pack").await.unwrap();
        assert!(
            !up.is_empty(),
            "upload-pack advertisement should be non-empty"
        );
    }

    #[tokio::test]
    async fn advertise_refs_rejects_bad_input() {
        let storage = tempdir().unwrap();
        let config = StorageConfig {
            base_path: storage.path().to_path_buf(),
            ..Default::default()
        };
        RepositoryService::new(config.clone())
            .init("owner", "repo", Some("main"))
            .unwrap();
        let bare = config.repo_path("owner", "repo").unwrap();

        // an unknown service is refused, not spawned
        assert!(run_advertise_refs(&bare, "frob-pack").await.is_err());
        // a missing repository is a not-found, not a hang
        assert!(
            run_advertise_refs(&storage.path().join("nope.git"), "upload-pack")
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod merge_change_tests {
    use super::*;
    use std::path::Path;
    use std::process::Command as StdCommand;
    use tempfile::tempdir;

    fn git(cwd: Option<&Path>, args: &[&str]) -> std::process::Output {
        let mut cmd = StdCommand::new("git");
        // A git hook (this crate's own pre-commit runs these tests) exports
        // its repository's GIT_* variables; never let them aim at the wrong repo
        cmd.env_remove("GIT_DIR")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_WORK_TREE");
        if let Some(dir) = cwd {
            cmd.arg("-C").arg(dir);
        }
        cmd.args(args)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap()
    }

    fn ok(cwd: Option<&Path>, args: &[&str]) -> String {
        let out = git(cwd, args);
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[tokio::test]
    async fn merge_change_fast_forwards_or_refuses() {
        let storage = tempdir().unwrap();
        let bare = storage.path().join("o").join("r.git");
        git(
            None,
            &["init", "--bare", "-b", "main", bare.to_str().unwrap()],
        );

        let work = tempdir().unwrap();
        let w = work.path();
        git(Some(w), &["init", "-q", "-b", "main"]);
        std::fs::write(w.join("a.txt"), "a").unwrap();
        ok(Some(w), &["add", "."]);
        ok(Some(w), &["commit", "-q", "-m", "a"]);
        let a = ok(Some(w), &["rev-parse", "HEAD"]);
        ok(
            Some(w),
            &["push", "-q", bare.to_str().unwrap(), "main:main"],
        );

        // B builds on A (fast-forward candidate)
        std::fs::write(w.join("b.txt"), "b").unwrap();
        ok(Some(w), &["add", "."]);
        ok(Some(w), &["commit", "-q", "-m", "b"]);
        let b = ok(Some(w), &["rev-parse", "HEAD"]);
        ok(
            Some(w),
            &[
                "push",
                "-q",
                bare.to_str().unwrap(),
                "HEAD:refs/heads/feature",
            ],
        );

        // fast-forward: main (A) is an ancestor of B
        let (sha, mode) = merge_change(&bare, &b, "main").await.unwrap();
        assert_eq!(mode, "fast-forward");
        assert_eq!(sha, b);
        assert_eq!(
            ok(
                None,
                &["--git-dir", bare.to_str().unwrap(), "rev-parse", "main"]
            ),
            b
        );

        // already-merged: A is now contained in main (B)
        let (sha, mode) = merge_change(&bare, &a, "main").await.unwrap();
        assert_eq!(mode, "already-merged");
        assert_eq!(sha, b);

        // C diverges from A (sibling of B)
        ok(Some(w), &["reset", "--hard", "-q", &a]);
        std::fs::write(w.join("c.txt"), "c").unwrap();
        ok(Some(w), &["add", "."]);
        ok(Some(w), &["commit", "-q", "-m", "c"]);
        let c = ok(Some(w), &["rev-parse", "HEAD"]);
        ok(
            Some(w),
            &[
                "push",
                "-q",
                bare.to_str().unwrap(),
                "HEAD:refs/heads/other",
            ],
        );

        // diverged: main (B) and C diverged -> refused, main untouched (no
        // merge commit taking C's tree over B's work)
        let (sha, mode) = merge_change(&bare, &c, "main").await.unwrap();
        assert_eq!((sha.as_str(), mode.as_str()), ("", "out-of-date"));
        let bare_s = bare.to_str().unwrap();
        assert_eq!(ok(None, &["--git-dir", bare_s, "rev-parse", "main"]), b);
    }

    #[tokio::test]
    async fn diverged_or_unrelated_targets_are_refused_untouched() {
        let storage = tempdir().unwrap();
        let bare = storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap().to_string();
        ok(None, &["init", "-q", "--bare", "-b", "main", &bare_s]);

        let work = tempdir().unwrap();
        let w = Some(work.path());
        ok(w, &["init", "-q", "-b", "main"]);
        ok(w, &["commit", "-q", "--allow-empty", "-m", "base"]);
        let fork_point = ok(w, &["rev-parse", "HEAD"]);
        // Work only the target has
        std::fs::write(work.path().join("target.txt"), "t").unwrap();
        ok(w, &["add", "."]);
        ok(w, &["commit", "-q", "-m", "target only"]);
        let main_tip = ok(w, &["rev-parse", "HEAD"]);
        ok(w, &["push", "-q", &bare_s, "main:main"]);
        // A change that branched before it
        ok(w, &["checkout", "-q", "-b", "change", &fork_point]);
        std::fs::write(work.path().join("change.txt"), "c").unwrap();
        ok(w, &["add", "."]);
        ok(w, &["commit", "-q", "-m", "change"]);
        let change = ok(w, &["rev-parse", "HEAD"]);
        ok(w, &["push", "-q", &bare_s, "change:change"]);
        // A history sharing nothing with main
        ok(w, &["checkout", "-q", "--orphan", "orphan"]);
        ok(w, &["commit", "-q", "--allow-empty", "-m", "orphan"]);
        let orphan = ok(w, &["rev-parse", "HEAD"]);
        ok(w, &["push", "-q", &bare_s, "orphan:orphan"]);

        let main = || ok(None, &["--git-dir", &bare_s, "rev-parse", "main"]);

        // A diverged target is out of date, not rewritten
        let (sha, mode) = merge_change(&bare, &change, "main").await.unwrap();
        assert_eq!((sha.as_str(), mode.as_str()), ("", "out-of-date"));
        assert_eq!(main(), main_tip);

        // Unrelated histories are refused
        let (sha, mode) = merge_change(&bare, &orphan, "main").await.unwrap();
        assert_eq!((sha.as_str(), mode.as_str()), ("", "unrelated-histories"));
        assert_eq!(main(), main_tip);

        // A fast-forward is still allowed
        let (sha, mode) = merge_change(&bare, &main_tip, "main").await.unwrap();
        assert_eq!(mode, "already-merged");
        assert_eq!(sha, main_tip);
    }
}

#[cfg(test)]
mod routed_operation_tests {
    use super::*;
    use crate::proto::git_service_server::GitService as _;
    use std::path::Path;
    use std::process::Command as StdCommand;
    use tempfile::tempdir;

    fn git(cwd: Option<&Path>, args: &[&str]) -> std::process::Output {
        let mut cmd = StdCommand::new("git");
        // A git hook (this crate's own pre-commit runs these tests) exports
        // its repository's GIT_* variables; never let them aim at the wrong repo
        cmd.env_remove("GIT_DIR")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_WORK_TREE");
        if let Some(dir) = cwd {
            cmd.arg("-C").arg(dir);
        }
        cmd.args(args)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap()
    }

    fn ok(cwd: Option<&Path>, args: &[&str]) -> String {
        let out = git(cwd, args);
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn commit(w: &Path, file: &str) -> String {
        std::fs::write(w.join(file), file).unwrap();
        ok(Some(w), &["add", "."]);
        ok(Some(w), &["commit", "-q", "-m", file]);
        ok(Some(w), &["rev-parse", "HEAD"])
    }

    /// A bare `o/r.git` under a fresh storage root with history
    /// `a <- b (main)` and `a <- c (feature)`, plus an unrelated root `x (orphan)`
    struct Fixture {
        storage: tempfile::TempDir,
        a: String,
        b: String,
        c: String,
        x: String,
    }

    fn fixture() -> Fixture {
        let storage = tempdir().unwrap();
        let bare = storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap().to_string();
        ok(None, &["init", "-q", "--bare", "-b", "main", &bare_s]);

        let work = tempdir().unwrap();
        let dir = work.path();
        ok(Some(dir), &["init", "-q", "-b", "main"]);
        let root = commit(dir, "a.txt");
        let main_tip = commit(dir, "b.txt");
        ok(Some(dir), &["push", "-q", &bare_s, "main:main"]);
        ok(Some(dir), &["checkout", "-q", "-b", "feature", &root]);
        let feature_tip = commit(dir, "c.txt");
        ok(Some(dir), &["push", "-q", &bare_s, "feature:feature"]);
        ok(Some(dir), &["checkout", "-q", "--orphan", "orphan"]);
        let orphan_tip = commit(dir, "x.txt");
        ok(Some(dir), &["push", "-q", &bare_s, "orphan:orphan"]);

        Fixture {
            storage,
            a: root,
            b: main_tip,
            c: feature_tip,
            x: orphan_tip,
        }
    }

    fn service(storage: &Path) -> GitServiceImpl {
        GitServiceImpl::new(StorageConfig {
            base_path: storage.to_path_buf(),
            ..Default::default()
        })
    }

    fn repo(name: &str) -> Option<RepositoryPath> {
        Some(RepositoryPath {
            owner: "o".to_string(),
            name: name.to_string(),
        })
    }

    async fn base_of(svc: &GitServiceImpl, a: &str, b: &str) -> GetMergeBaseResponse {
        svc.get_merge_base(Request::new(GetMergeBaseRequest {
            repository: repo("r"),
            ref_a: a.to_string(),
            ref_b: b.to_string(),
        }))
        .await
        .unwrap()
        .into_inner()
    }

    #[tokio::test]
    async fn merge_base_finds_the_common_ancestor_or_reports_none() {
        let f = fixture();
        let svc = service(f.storage.path());

        let found = base_of(&svc, "refs/heads/main", "refs/heads/feature").await;
        assert!(found.found);
        assert_eq!(found.oid, f.a);

        // An ancestor is its own merge base with a descendant
        assert_eq!(base_of(&svc, &f.a, &f.b).await.oid, f.a);

        // Unrelated histories, an unknown ref and an option-like ref find nothing
        for (one, two) in [
            (f.b.as_str(), f.x.as_str()),
            ("refs/heads/missing", "main"),
            ("--all", "main"),
        ] {
            let none = base_of(&svc, one, two).await;
            assert!(!none.found, "{one} vs {two}");
            assert_eq!(none.oid, "");
        }

        // A missing repository is NOT_FOUND, not an empty answer
        let missing = svc
            .get_merge_base(Request::new(GetMergeBaseRequest {
                repository: repo("missing"),
                ref_a: "main".to_string(),
                ref_b: "main".to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);
    }

    async fn record(svc: &GitServiceImpl, change_id: &str, oid: &str) -> Result<bool, Status> {
        svc.record_merge_intent(Request::new(RecordMergeIntentRequest {
            repository: repo("r"),
            change_id: change_id.to_string(),
            oid: oid.to_string(),
        }))
        .await
        .map(|r| r.into_inner().recorded)
    }

    #[tokio::test]
    async fn merge_intent_is_create_only_and_never_touches_branches() {
        let f = fixture();
        let svc = service(f.storage.path());
        let bare = f.storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap();
        let branches_before = ok(None, &["--git-dir", bare_s, "for-each-ref", "refs/heads"]);

        assert!(record(&svc, "chg-1", &f.c).await.unwrap());
        assert_eq!(
            ok(
                None,
                &[
                    "--git-dir",
                    bare_s,
                    "rev-parse",
                    "refs/arbor/merge-intent/chg-1"
                ]
            ),
            f.c
        );

        // Idempotent for the same commit, refused (and unmoved) for another
        assert!(record(&svc, "chg-1", &f.c).await.unwrap());
        assert!(!record(&svc, "chg-1", &f.b).await.unwrap());
        assert_eq!(
            ok(
                None,
                &[
                    "--git-dir",
                    bare_s,
                    "rev-parse",
                    "refs/arbor/merge-intent/chg-1"
                ]
            ),
            f.c
        );

        // Bad input is rejected before anything is written
        let missing_commit = "0".repeat(40);
        for (change_id, oid, code) in [
            ("chg-2", "main", tonic::Code::InvalidArgument),
            ("bad..id", f.c.as_str(), tonic::Code::InvalidArgument),
            ("-x", f.c.as_str(), tonic::Code::InvalidArgument),
            ("chg-2", missing_commit.as_str(), tonic::Code::NotFound),
        ] {
            assert_eq!(record(&svc, change_id, oid).await.unwrap_err().code(), code);
        }

        assert_eq!(
            ok(None, &["--git-dir", bare_s, "for-each-ref", "refs/heads"]),
            branches_before
        );
    }

    #[tokio::test]
    async fn repository_size_is_measured_on_this_volume() {
        let f = fixture();
        let svc = service(f.storage.path());

        let size = svc
            .get_repository_size(Request::new(GetRepositorySizeRequest {
                repository: repo("r"),
            }))
            .await
            .unwrap()
            .into_inner()
            .size_bytes;
        assert!(size > 0);

        let missing = svc
            .get_repository_size(Request::new(GetRepositorySizeRequest {
                repository: repo("missing"),
            }))
            .await
            .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);
    }

    fn test_clone<'a>(allowed_protocols: &'a str, git_config: &'a [String]) -> CloneOptions<'a> {
        CloneOptions {
            depth: 0,
            single_branch: false,
            branch: "",
            allowed_protocols,
            git_config,
            stored_url: None,
            timeout: std::time::Duration::from_secs(30),
        }
    }

    #[tokio::test]
    async fn clone_creates_a_bare_copy_and_never_overwrites() {
        let f = fixture();
        let source = f.storage.path().join("o").join("r.git");
        let url = format!("file://{}", source.display());
        let target = f.storage.path().join("o").join("copy.git");

        // file:// is only reachable here because the test allows it explicitly
        clone_repository(&target, &url, &test_clone("file", &[]))
            .await
            .unwrap();
        let target_s = target.to_str().unwrap();
        assert_eq!(ok(None, &["--git-dir", target_s, "rev-parse", "main"]), f.b);
        assert_eq!(
            ok(None, &["--git-dir", target_s, "rev-parse", "feature"]),
            f.c
        );
        // A clone keeps reflogs, so a bad ref update stays recoverable
        assert_eq!(
            ok(
                None,
                &["--git-dir", target_s, "config", "core.logAllRefUpdates"]
            ),
            "always"
        );

        // The stored remote URL is the credential-free one
        let stored = f.storage.path().join("o").join("stored.git");
        clone_repository(
            &stored,
            &url,
            &CloneOptions {
                stored_url: Some("https://git.example.com/o/r.git"),
                ..test_clone("file", &[])
            },
        )
        .await
        .unwrap();
        assert_eq!(
            ok(
                None,
                &[
                    "--git-dir",
                    stored.to_str().unwrap(),
                    "config",
                    "remote.origin.url"
                ]
            ),
            "https://git.example.com/o/r.git"
        );

        // An existing target is refused, untouched
        let again = clone_repository(&target, &url, &test_clone("file", &[]))
            .await
            .unwrap_err();
        assert_eq!(again.code(), tonic::Code::AlreadyExists);
        assert_eq!(ok(None, &["--git-dir", target_s, "rev-parse", "main"]), f.b);

        // With the production protocol list a local remote fails and leaves nothing
        let blocked = f.storage.path().join("o").join("blocked.git");
        assert!(
            clone_repository(&blocked, &url, &test_clone("http:https", &[]))
                .await
                .is_err()
        );
        assert!(!blocked.exists());
    }

    #[tokio::test]
    async fn clone_only_accepts_http_remotes() {
        let storage = tempdir().unwrap();
        let svc = service(storage.path());

        for url in [
            "file:///etc",
            "/var/lib/arbor-git/o/r.git",
            "ssh://host/r.git",
            "git@host:r.git",
            "ext::sh -c touch% /tmp/x",
            "--upload-pack=touch /tmp/x",
            "https://host/r.git\nx",
            "http://127.0.0.1/r.git",
            "http://169.254.169.254/latest/meta-data",
            "http://arbor-api.fractal-arbor.svc.cluster.local/r.git",
            "http://[::1]/r.git",
        ] {
            let err = svc
                .clone_repository(Request::new(CloneRepositoryRequest {
                    repository: repo("r"),
                    url: url.to_string(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{url}");
        }
        assert!(!storage.path().join("o").exists());
    }

    /// Accept connections on a local listener, answering each with `reply` and
    /// counting them
    fn http_stub(reply: String) -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::{Read, Write};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                counter.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(reply.as_bytes());
            }
        });
        (port, hits)
    }

    #[tokio::test]
    async fn a_vetted_clone_never_follows_a_redirect() {
        use std::sync::atomic::Ordering;

        let storage = tempdir().unwrap();
        // The redirect target stands in for an internal host the vetted
        // remote bounces the fetch to
        let (internal_port, internal_hits) =
            http_stub("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string());
        let (remote_port, remote_hits) = http_stub(format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{internal_port}/r.git/info/refs?service=git-upload-pack\r\nContent-Length: 0\r\n\r\n"
        ));
        let url = format!("http://127.0.0.1:{remote_port}/r.git");

        // Control: plain git follows the initial redirect to the internal host
        let followed = storage.path().join("o").join("followed.git");
        let _ = clone_repository(&followed, &url, &test_clone("http:https", &[])).await;
        assert!(internal_hits.load(Ordering::SeqCst) > 0);

        // With the hardening a vetted clone runs with, the redirect is refused
        internal_hits.store(0, Ordering::SeqCst);
        let hardening: Vec<String> = crate::git::remote::FETCH_HARDENING
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let refused = storage.path().join("o").join("refused.git");
        assert!(
            clone_repository(&refused, &url, &test_clone("http:https", &hardening))
                .await
                .is_err()
        );
        assert!(remote_hits.load(Ordering::SeqCst) > 0);
        assert_eq!(internal_hits.load(Ordering::SeqCst), 0);
        assert!(!refused.exists());
    }

    #[tokio::test]
    async fn git_connects_to_the_pinned_address_even_for_a_trailing_dot_host() {
        use std::sync::atomic::Ordering;

        let (port, hits) =
            http_stub("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string());
        // `.invalid` never resolves, so the stub is only reached through the pin
        let vetted = crate::git::remote::vet_clone_url_with(
            &format!("http://Pin-Check.Example.INVALID.:{port}/r.git"),
            |_, _| std::future::ready(Ok(vec!["93.184.216.34".parse().unwrap()])),
        )
        .await
        .unwrap();
        // Stand the local stub in for the vetted public address
        let git_config: Vec<String> = vetted
            .git_config
            .iter()
            .map(|setting| setting.replace("93.184.216.34", "127.0.0.1"))
            .collect();

        let storage = tempdir().unwrap();
        let target = storage.path().join("o").join("pinned.git");
        let _ =
            clone_repository(&target, &vetted.url, &test_clone("http:https", &git_config)).await;
        assert!(hits.load(Ordering::SeqCst) > 0, "git bypassed the pin");
    }

    #[tokio::test]
    async fn a_stalled_clone_is_killed_and_cleaned_up() {
        // A remote that accepts the connection and never answers
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            // Hold every connection open without ever writing to it
            for stream in listener.incoming().flatten() {
                std::mem::forget(stream);
            }
        });

        let storage = tempdir().unwrap();
        let target = storage.path().join("o").join("stalled.git");
        let err = clone_repository(
            &target,
            &format!("http://127.0.0.1:{port}/r.git"),
            &CloneOptions {
                timeout: std::time::Duration::from_secs(1),
                ..test_clone("http:https", &[])
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn deleting_a_tag_leaves_the_same_named_branch() {
        let f = fixture();
        let svc = service(f.storage.path());
        let bare = f.storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap();
        ok(None, &["--git-dir", bare_s, "branch", "release", &f.a]);
        ok(None, &["--git-dir", bare_s, "tag", "release", &f.b]);

        let deleted = svc
            .delete_tag(Request::new(DeleteTagRequest {
                repository: repo("r"),
                name: "release".to_string(),
            }))
            .await
            .unwrap()
            .into_inner()
            .deleted;
        assert!(deleted);

        assert_eq!(ok(None, &["--git-dir", bare_s, "tag", "--list"]), "");
        assert_eq!(
            ok(
                None,
                &["--git-dir", bare_s, "rev-parse", "refs/heads/release"]
            ),
            f.a
        );
    }

    #[tokio::test]
    async fn crafted_ref_names_never_cross_ref_kinds_or_delete_the_default() {
        let f = fixture();
        let svc = service(f.storage.path());
        let bare = f.storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap();
        ok(None, &["--git-dir", bare_s, "tag", "v1", &f.a]);
        let refs_before = ok(None, &["--git-dir", bare_s, "for-each-ref"]);

        let delete_tag = |name: &str| {
            svc.delete_tag(Request::new(DeleteTagRequest {
                repository: repo("r"),
                name: name.to_string(),
            }))
        };
        // A "tag" named refs/heads/main must not delete the default branch
        for name in ["refs/heads/main", "refs/heads/feature", "refs/tags/v1"] {
            assert_eq!(
                delete_tag(name).await.unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{name}"
            );
        }

        let delete_branch = |name: &str, force: bool| {
            svc.delete_branch(Request::new(DeleteBranchRequest {
                repository: repo("r"),
                name: name.to_string(),
                force,
            }))
        };
        // A "branch" named refs/tags/v1 must not delete the tag, and HEAD's
        // branch is never deleted, forced or not
        for (name, force) in [
            ("refs/tags/v1", false),
            ("refs/heads/feature", false),
            ("main", false),
            ("main", true),
        ] {
            assert_eq!(
                delete_branch(name, force).await.unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{name} force={force}"
            );
        }

        for name in ["refs/tags/x", "refs/heads/x", "a..b", "-x"] {
            let created = svc
                .create_branch(Request::new(CreateBranchRequest {
                    repository: repo("r"),
                    name: name.to_string(),
                    start_point: f.a.clone(),
                }))
                .await;
            assert_eq!(
                created.err().unwrap().code(),
                tonic::Code::InvalidArgument,
                "{name}"
            );
            let tagged = svc
                .create_tag(Request::new(CreateTagRequest {
                    repository: repo("r"),
                    name: name.to_string(),
                    target: f.a.clone(),
                    ..Default::default()
                }))
                .await;
            assert_eq!(
                tagged.err().unwrap().code(),
                tonic::Code::InvalidArgument,
                "{name}"
            );
        }

        assert_eq!(
            ok(None, &["--git-dir", bare_s, "for-each-ref"]),
            refs_before
        );

        // A plain short name still works and only touches its own kind
        assert!(delete_tag("v1").await.unwrap().into_inner().deleted);
        assert!(
            delete_branch("feature", false)
                .await
                .unwrap()
                .into_inner()
                .deleted
        );
        assert_eq!(
            ok(None, &["--git-dir", bare_s, "rev-parse", "refs/heads/main"]),
            f.b
        );
    }

    #[tokio::test]
    async fn tree_and_blob_reads_report_absence_as_not_found() {
        let f = fixture();
        let svc = service(f.storage.path());

        // A directory missing at this ref (e.g. the base side of a file added
        // under a new directory) is NOT_FOUND rather than INTERNAL
        let tree = svc
            .get_tree(Request::new(GetTreeRequest {
                repository: repo("r"),
                r#ref: "main".to_string(),
                path: "no/such/dir".to_string(),
                recursive: false,
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(tree.code(), tonic::Code::NotFound);

        let blob = svc
            .get_blob(Request::new(GetBlobRequest {
                repository: repo("r"),
                oid: "0".repeat(40),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(blob.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn rpcs_refuse_traversal_paths_as_invalid_argument() {
        let storage = tempdir().unwrap();
        let base = storage.path().join("repos");
        let svc = service(&base);
        RepositoryService::new(StorageConfig {
            base_path: base.clone(),
            ..Default::default()
        })
        .init("bob", "site", Some("main"))
        .unwrap();
        let bob = base.join("bob/site.git");

        let bad = |owner: &str, name: &str| {
            Some(RepositoryPath {
                owner: owner.to_string(),
                name: name.to_string(),
            })
        };

        let delete = svc
            .delete_repository(Request::new(DeleteRepositoryRequest {
                repository: bad("o", "../bob/site"),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(delete.code(), tonic::Code::InvalidArgument);

        let init = svc
            .init_repository(Request::new(InitRepositoryRequest {
                repository: bad("..", "escape"),
                default_branch: String::new(),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(init.code(), tonic::Code::InvalidArgument);
        assert!(!storage.path().join("escape.git").exists());

        let rename = svc
            .rename_repository(Request::new(RenameRepositoryRequest {
                repository: bad("bob", "site"),
                new_name: "site".to_string(),
                new_owner: "../elsewhere".to_string(),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(rename.code(), tonic::Code::InvalidArgument);

        let exists = svc
            .repository_exists(Request::new(RepositoryExistsRequest {
                repository: bad("o/../bob", "site"),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(exists.code(), tonic::Code::InvalidArgument);

        let tree = svc
            .get_tree(Request::new(GetTreeRequest {
                repository: bad("", "site"),
                r#ref: "main".to_string(),
                path: String::new(),
                recursive: false,
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(tree.code(), tonic::Code::InvalidArgument);

        let advertise = svc
            .advertise_refs(Request::new(AdvertiseRefsRequest {
                repository: bad("bob", "..\\site"),
                service: "upload-pack".to_string(),
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(advertise.code(), tonic::Code::InvalidArgument);

        // The neighbor the traversals aimed at is still there
        assert!(bob.join("HEAD").exists());
    }
}
