//! Write a commit of file changes straight onto a branch, without a push.
//!
//! The caller (arbor-api) authorizes the write; this module only does the git
//! work safely: it validates every path and checks the branch before building
//! anything, builds the new tree from the parent commit's tree in memory, and
//! writes the objects to the repository only while holding the branch lock
//! with the compare-and-swap already verified. A refused or lost write leaves
//! no object behind. Every update is a fast-forward of the branch. No hooks run.

use std::collections::BTreeSet;

use std::time::Duration;

use gix::ObjectId;
use gix::lock::acquire::Fail;
use gix::objs::Write as _;
use gix::objs::tree::EntryKind;
use gix::refs::Target;
use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit, RefLog};
use tracing::instrument;

use super::commits::GitActor;
use super::refs::qualified_ref_name;
use super::{GitError, Result};

/// Most files one commit may change
pub const MAX_COMMIT_FILES: usize = 100;

/// Largest content one file in a commit may have, in bytes (16 MiB, room for
/// a large lockfile)
pub const MAX_COMMIT_FILE_BYTES: usize = 16 * 1_048_576;

/// Longest repo-relative path a commit may touch, in bytes
pub const MAX_COMMIT_PATH_BYTES: usize = 4096;

/// Most content one commit may carry across all its files, in bytes (24 MiB)
pub const MAX_COMMIT_TOTAL_BYTES: usize = 24 * 1_048_576;

/// Largest gRPC message the service decodes, in bytes (32 MiB): the largest
/// commit's content plus room for its paths, message and envelope
pub const MAX_GRPC_MESSAGE_BYTES: usize = 32 * 1_048_576;

// The largest well-formed commit (every byte of content, every path at its
// longest) must fit one message with room left for the message and envelope
const _: () = assert!(
    MAX_COMMIT_TOTAL_BYTES + MAX_COMMIT_FILES * MAX_COMMIT_PATH_BYTES + 1_048_576
        <= MAX_GRPC_MESSAGE_BYTES
);

/// What happens to one file.
pub enum FileChange {
    /// Replace or create the file with this full content
    Write(Vec<u8>),
    /// Remove the file
    Delete,
}

impl std::fmt::Debug for FileChange {
    // Never dump file content into logs, only its size
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Write(content) => write!(f, "Write({} bytes)", content.len()),
            Self::Delete => f.write_str("Delete"),
        }
    }
}

/// One file change at a repo-relative POSIX path.
#[derive(Debug)]
pub struct FileEdit {
    pub path: String,
    pub change: FileChange,
}

/// A request to commit file changes onto a branch.
#[derive(Debug)]
pub struct CommitFilesInput {
    /// Short branch name (no `refs/heads/`)
    pub branch: String,
    /// The commit whose tree the changes apply to, and the new commit's parent
    pub parent_oid: String,
    /// `None` creates the branch (refused if it exists); `Some` requires the
    /// branch to point at this commit, which must also be `parent_oid`, so an
    /// update is always a fast-forward
    pub expected_ref_oid: Option<String>,
    pub message: String,
    /// Author and committer; a zero timestamp means now
    pub author: GitActor,
    pub files: Vec<FileEdit>,
}

/// How a commit request ended. Every variant other than `Committed` left the
/// branch untouched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitFilesOutcome {
    /// The new commit, now the branch tip
    Committed(String),
    /// The branch is not at the expected commit, or no longer exists
    RefMoved,
    /// Creation was requested but the branch already exists
    RefExists,
    /// The changes leave the parent's tree as it is
    Unchanged,
}

impl CommitFilesOutcome {
    /// The wire status string for this outcome.
    pub const fn status(&self) -> &'static str {
        match self {
            Self::Committed(_) => "committed",
            Self::RefMoved => "ref-moved",
            Self::RefExists => "ref-exists",
            Self::Unchanged => "unchanged",
        }
    }

    /// The new commit id, or an empty string when nothing was committed.
    pub fn commit_oid(&self) -> &str {
        match self {
            Self::Committed(oid) => oid,
            _ => "",
        }
    }
}

/// How long to wait for the branch lock before reporting it busy
const REF_LOCK_WAIT: Duration = Duration::from_millis(100);

fn invalid(message: impl Into<String>) -> GitError {
    GitError::InvalidArgument(message.into())
}

/// Commit `input.files` onto `refs/heads/<branch>` of `repo`.
///
/// The new tree is the parent commit's tree with every change applied: blobs
/// are written, nested trees created or updated, deleted entries removed, and
/// directories left empty dropped. A new file gets mode 100644 and a replaced
/// regular file keeps its mode.
///
/// The branch is checked before anything is built, and the objects are built
/// in memory. They reach the repository only after the ref transaction holds
/// the branch lock and has verified the expected previous value, so a request
/// that is refused, or that loses a race to a concurrent writer, writes no
/// object and moves nothing.
///
/// # Errors
///
/// [`GitError::InvalidArgument`] for a malformed request (caps, paths, branch
/// name, oids, a parent that is not the expected head, author or message) or a
/// change the parent tree cannot take, all checked before any object is
/// written. [`GitError::ObjectNotFound`] when `parent_oid` names no commit in
/// the repository. [`GitError::RefLocked`] when the branch lock cannot be
/// taken.
#[instrument(skip_all, fields(branch = %input.branch, files = input.files.len()))]
pub fn commit_files(
    repo: &gix::Repository,
    input: &CommitFilesInput,
) -> Result<CommitFilesOutcome> {
    validate_request(input)?;
    let ref_name = qualified_ref_name("refs/heads/", &input.branch)
        .map_err(|_| invalid(format!("invalid branch name: {}", input.branch)))?;
    let parent = parse_oid(repo, &input.parent_oid, "parent_oid")?;
    let expected = input
        .expected_ref_oid
        .as_deref()
        .map(|oid| parse_oid(repo, oid, "expected_ref_oid"))
        .transpose()?;
    if expected.is_some_and(|expected| expected != parent) {
        return Err(invalid(
            "parent_oid must be expected_ref_oid: an update only fast-forwards the branch",
        ));
    }

    // Refuse a stale request before building anything
    let current = repo
        .try_find_reference(ref_name.as_str())
        .map_err(|e| GitError::Gix(e.to_string()))?
        .map(|reference| reference.target().try_id().map(ToOwned::to_owned));
    match (expected, current) {
        (None, Some(_)) => return Ok(CommitFilesOutcome::RefExists),
        (Some(_), None) => return Ok(CommitFilesOutcome::RefMoved),
        (Some(expected), Some(current)) if current != Some(expected) => {
            return Ok(CommitFilesOutcome::RefMoved);
        }
        _ => {}
    }

    let not_found = || GitError::ObjectNotFound {
        oid: input.parent_oid.clone(),
    };
    let parent_commit = repo
        .try_find_object(parent)
        .map_err(|e| GitError::Gix(e.to_string()))?
        .ok_or_else(not_found)?
        .try_into_commit()
        .map_err(|_| not_found())?;
    let parent_tree_id = parent_commit
        .tree_id()
        .map_err(|e| GitError::Gix(e.to_string()))?
        .detach();

    // Resolve every change against the parent tree before building anything
    let kinds = input
        .files
        .iter()
        .map(|file| entry_kind(repo, parent_tree_id, file))
        .collect::<Result<Vec<_>>>()?;

    // Build in memory: nothing reaches the repository unless the ref moves
    let mut staged = repo.clone().with_object_memory();
    let mut editor = staged
        .edit_tree(parent_tree_id)
        .map_err(|e| GitError::Gix(e.to_string()))?;
    for (file, kind) in input.files.iter().zip(kinds) {
        match &file.change {
            FileChange::Write(content) => {
                let blob = staged
                    .write_blob(content)
                    .map_err(|e| GitError::Gix(e.to_string()))?;
                editor.upsert(file.path.as_str(), kind, blob)
            }
            FileChange::Delete => editor.remove(file.path.as_str()),
        }
        .map_err(|e| GitError::Gix(e.to_string()))?;
    }
    let tree_id = editor
        .write()
        .map_err(|e| match e {
            gix::object::tree::editor::write::Error::InvalidFilename { filename, .. } => {
                invalid(format!("invalid file name: {filename}"))
            }
            other => GitError::Gix(other.to_string()),
        })?
        .detach();

    if tree_id == parent_tree_id {
        return Ok(CommitFilesOutcome::Unchanged);
    }

    let signature = signature(&input.author);
    let mut message = input.message.clone();
    if !message.ends_with('\n') {
        message.push('\n');
    }
    let commit = gix::objs::Commit {
        tree: tree_id,
        parents: std::iter::once(parent).collect(),
        author: signature.clone(),
        committer: signature.clone(),
        encoding: None,
        message: message.into(),
        extra_headers: Vec::new(),
    };
    let commit_id = staged
        .write_object(&commit)
        .map_err(|e| GitError::Gix(e.to_string()))?
        .detach();

    let summary = input.message.lines().next().unwrap_or_default();
    let edit = RefEdit {
        change: Change::Update {
            log: LogChange {
                mode: RefLog::AndReference,
                force_create_reflog: false,
                message: format!("commit: {summary}").into(),
            },
            expected: expected.map_or(PreviousValue::MustNotExist, |oid| {
                PreviousValue::MustExistAndMatch(Target::Object(oid))
            }),
            new: Target::Object(commit_id),
        },
        name: ref_name
            .as_str()
            .try_into()
            .map_err(|_| invalid(format!("invalid branch name: {}", input.branch)))?,
        deref: false,
    };

    // Take the branch lock and verify the compare-and-swap first
    let lock_wait = Fail::AfterDurationWithBackoff(REF_LOCK_WAIT);
    let transaction = match repo
        .refs
        .transaction()
        .prepare([edit], lock_wait, lock_wait)
    {
        Ok(transaction) => transaction,
        Err(err) => {
            use gix::refs::file::transaction::prepare::Error as Prepare;
            return match err {
                Prepare::ReferenceOutOfDate { .. } | Prepare::MustExist { .. } => {
                    Ok(CommitFilesOutcome::RefMoved)
                }
                Prepare::MustNotExist { .. } => Ok(CommitFilesOutcome::RefExists),
                Prepare::LockAcquire { .. } => Err(GitError::RefLocked {
                    reference: ref_name,
                }),
                other => Err(GitError::Gix(other.to_string())),
            };
        }
    };

    // Under the lock: persist the staged objects, then move the branch. A
    // failure here drops the transaction, which releases the lock untouched
    let objects = staged.objects.take_object_memory().unwrap_or_default();
    for (id, (kind, data)) in objects.iter() {
        let written = repo
            .objects
            .write_buf(*kind, data)
            .map_err(|e| GitError::Gix(e.to_string()))?;
        if written != *id {
            return Err(GitError::Gix(format!(
                "object {id} was stored as {written}"
            )));
        }
    }

    let mut time_buf = gix::date::parse::TimeBuf::default();
    transaction
        .commit(Some(signature.to_ref(&mut time_buf)))
        .map_err(|e| GitError::Gix(e.to_string()))?;

    Ok(CommitFilesOutcome::Committed(commit_id.to_string()))
}

/// Check the request's caps, message, author and paths, without the repository
fn validate_request(input: &CommitFilesInput) -> Result<()> {
    if input.files.is_empty() {
        return Err(invalid("at least one file is required"));
    }
    if input.files.len() > MAX_COMMIT_FILES {
        return Err(invalid(format!(
            "at most {MAX_COMMIT_FILES} files may change in one commit"
        )));
    }
    if input.message.trim().is_empty() {
        return Err(invalid("a commit message is required"));
    }
    if input.message.contains('\0') {
        return Err(invalid("the commit message contains a NUL byte"));
    }
    validate_identity(&input.author.name, "name")?;
    validate_identity(&input.author.email, "email")?;

    let total: usize = input
        .files
        .iter()
        .map(|file| match &file.change {
            FileChange::Write(content) => content.len(),
            FileChange::Delete => 0,
        })
        .sum();
    if total > MAX_COMMIT_TOTAL_BYTES {
        return Err(invalid(format!(
            "a commit may carry at most {MAX_COMMIT_TOTAL_BYTES} bytes of content"
        )));
    }

    let mut paths = BTreeSet::new();
    for file in &input.files {
        validate_path(&file.path)?;
        if let FileChange::Write(content) = &file.change
            && content.len() > MAX_COMMIT_FILE_BYTES
        {
            return Err(invalid(format!(
                "{} is larger than {MAX_COMMIT_FILE_BYTES} bytes",
                file.path
            )));
        }
        if !paths.insert(file.path.as_str()) {
            return Err(invalid(format!("{} is changed more than once", file.path)));
        }
    }

    // A path that is also a directory of another changed path can never apply
    // cleanly (a file cannot hold entries, and a deleted path must be a file)
    for path in &paths {
        for (idx, _) in path.match_indices('/') {
            if paths.contains(&path[..idx]) {
                return Err(invalid(format!(
                    "{} is changed as a file and as a directory of {path}",
                    &path[..idx]
                )));
            }
        }
    }
    Ok(())
}

/// Reject an author name or email that would corrupt the commit header
fn validate_identity(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(invalid(format!("the author {field} is required")));
    }
    if value.contains(['<', '>', '\n', '\0']) {
        return Err(invalid(format!("the author {field} is malformed")));
    }
    Ok(())
}

/// Validate a repo-relative path. Anything not already normalized is
/// rejected, never rewritten
fn validate_path(path: &str) -> Result<()> {
    let bad = |why: &str| invalid(format!("invalid path {path:?}: {why}"));
    if path.is_empty() {
        return Err(bad("empty"));
    }
    if path.len() > MAX_COMMIT_PATH_BYTES {
        return Err(bad("too long"));
    }
    if path.contains('\0') {
        return Err(bad("contains a NUL byte"));
    }
    if path.contains('\\') {
        return Err(bad("contains a backslash"));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(bad("leading or trailing slash"));
    }
    // Also refuse names that only some filesystems read as `.git`
    let options = gix::validate::path::component::Options {
        protect_windows: false,
        protect_hfs: true,
        protect_ntfs: true,
    };
    for component in path.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(bad("empty, . or .. component"));
        }
        if component.eq_ignore_ascii_case(".git") {
            return Err(bad(".git component"));
        }
        gix::validate::path::component(component.into(), None, options)
            .map_err(|e| bad(&e.to_string()))?;
    }
    Ok(())
}

/// Parse a full object id of the repository's hash kind
fn parse_oid(repo: &gix::Repository, oid: &str, field: &str) -> Result<ObjectId> {
    ObjectId::from_hex(oid.as_bytes())
        .ok()
        .filter(|id| id.kind() == repo.object_hash())
        .ok_or_else(|| invalid(format!("{field} must be a full object id")))
}

/// The tree entry kind a change writes, checked against the parent tree: a
/// new file is a regular file, a replaced file keeps its mode, and only an
/// existing regular or executable file may be replaced or deleted
fn entry_kind(repo: &gix::Repository, root: ObjectId, file: &FileEdit) -> Result<EntryKind> {
    let path = file.path.as_str();
    let gix_err = |e: &dyn std::fmt::Display| GitError::Gix(e.to_string());
    let (name, dirs) = match path.rsplit_once('/') {
        Some((dirs, name)) => (name, Some(dirs)),
        None => (path, None),
    };

    let mut tree_id = root;
    for dir in dirs.into_iter().flat_map(|d| d.split('/')) {
        let tree = repo.find_tree(tree_id).map_err(|e| gix_err(&e))?;
        match tree.find_entry(dir) {
            Some(entry) if entry.mode().is_tree() => tree_id = entry.object_id(),
            Some(_) => {
                return Err(invalid(format!(
                    "a parent directory of {path} is a file in the parent commit"
                )));
            }
            // Everything below a missing directory is new
            None => return new_entry(file),
        }
    }

    let tree = repo.find_tree(tree_id).map_err(|e| gix_err(&e))?;
    let Some(existing) = tree.find_entry(name).map(|entry| entry.mode().kind()) else {
        return new_entry(file);
    };
    match existing {
        EntryKind::Blob | EntryKind::BlobExecutable => Ok(existing),
        EntryKind::Tree | EntryKind::Link | EntryKind::Commit => Err(invalid(format!(
            "{path} is a directory, symlink or submodule in the parent commit"
        ))),
    }
}

/// A change to a path the parent tree does not have: a write creates a
/// regular file, a delete is refused
fn new_entry(file: &FileEdit) -> Result<EntryKind> {
    match file.change {
        FileChange::Write(_) => Ok(EntryKind::Blob),
        FileChange::Delete => Err(invalid(format!(
            "{} does not exist in the parent commit",
            file.path
        ))),
    }
}

/// The author signature; a zero timestamp means now
fn signature(author: &GitActor) -> gix::actor::Signature {
    let seconds = if author.timestamp == 0 {
        chrono::Utc::now().timestamp()
    } else {
        author.timestamp
    };
    gix::actor::Signature {
        name: author.name.as_str().into(),
        email: author.email.as_str().into(),
        time: gix::date::Time {
            seconds,
            offset: author.offset_minutes.saturating_mul(60),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_rejected_not_normalized() {
        for path in [
            "",
            "..",
            "a/../b",
            "./a",
            "a/./b",
            "a//b",
            "/a",
            "a/",
            ".git",
            ".git/config",
            "x/.GIT/y",
            "x/.Git",
            "a\\b",
            "a\0b",
            "git~1/config",
        ] {
            assert!(validate_path(path).is_err(), "{path:?}");
        }
        assert!(validate_path(&"a".repeat(MAX_COMMIT_PATH_BYTES + 1)).is_err());

        for path in [
            "a",
            "a/b/c.txt",
            ".gitkeep/x.yml",
            ".gitignore",
            "dir.git/x",
            "a b/c",
        ] {
            assert!(validate_path(path).is_ok(), "{path:?}");
        }
        assert!(validate_path(&"a".repeat(MAX_COMMIT_PATH_BYTES)).is_ok());
    }

    #[test]
    fn outcomes_map_to_wire_statuses() {
        let committed = CommitFilesOutcome::Committed("abc".to_string());
        assert_eq!(committed.status(), "committed");
        assert_eq!(committed.commit_oid(), "abc");
        assert_eq!(CommitFilesOutcome::RefMoved.status(), "ref-moved");
        assert_eq!(CommitFilesOutcome::RefExists.status(), "ref-exists");
        assert_eq!(CommitFilesOutcome::Unchanged.status(), "unchanged");
        assert_eq!(CommitFilesOutcome::Unchanged.commit_oid(), "");
    }
}
