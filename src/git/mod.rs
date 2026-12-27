pub mod commits;
pub mod diff;
pub mod hook;
pub mod locks;
pub mod operations;
pub mod refs;
pub mod remote;
pub mod repository;
pub mod scope_match;
pub mod trees;
pub mod write;

pub use commits::CommitService;
pub use diff::DiffService;
pub use operations::OperationsService;
pub use refs::RefService;
pub use repository::RepositoryService;
pub use trees::TreeService;

use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum GitError {
    #[error("Repository not found: {owner}/{name}")]
    RepositoryNotFound { owner: String, name: String },

    #[error("Reference not found: {reference}")]
    RefNotFound { reference: String },

    #[error("Object not found: {oid}")]
    ObjectNotFound { oid: String },

    #[error("Invalid reference: {reference}")]
    InvalidRef { reference: String },

    #[error("Merge conflict in {path}")]
    MergeConflict { path: String },

    #[error("Repository already exists: {owner}/{name}")]
    RepositoryExists { owner: String, name: String },

    #[error("Invalid argument: {0}")]
    InvalidArgument(String),

    #[error("Reference is locked: {reference}")]
    RefLocked { reference: String },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Git error: {0}")]
    Gix(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl From<gix::open::Error> for GitError {
    fn from(err: gix::open::Error) -> Self {
        Self::Gix(err.to_string())
    }
}

impl From<gix::reference::find::existing::Error> for GitError {
    fn from(err: gix::reference::find::existing::Error) -> Self {
        Self::Gix(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, GitError>;

/// Name of the directory under the storage base that holds the pre-receive
/// hook; never a valid repository owner
const HOOKS_DIR: &str = ".arbor-hooks";

/// Owner of every repository stored under its id, `_id/<uuid>.git`, rather than
/// under its owner's name; never a username
pub const ID_OWNER: &str = "_id";

/// Whether a name is a UUID in its one canonical spelling (lowercase,
/// hyphenated), so an id never has two directories
fn is_repository_id(name: &str) -> bool {
    name.len() == 36
        && name.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

/// Check that a repository owner or name is one plain path segment.
///
/// It must not be empty, `.` or `..`, and must be free of path separators and
/// NUL, so joining it onto a directory can never climb out of it or land
/// somewhere absolute
pub fn check_path_segment(kind: &str, segment: &str) -> Result<()> {
    let plain = !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment.contains(['/', '\\', '\0']);

    if plain {
        Ok(())
    } else {
        Err(GitError::InvalidArgument(format!("invalid {kind}")))
    }
}

/// Check that an owner and name can address a repository.
///
/// Each must be one plain path segment (see [`check_path_segment`]), and the
/// owner must not be the hooks directory. Under [`ID_OWNER`] only a canonical
/// UUID is a name
pub fn check_repository(owner: &str, name: &str) -> Result<()> {
    check_path_segment("owner", owner)?;
    check_path_segment("name", name)?;
    if owner == HOOKS_DIR {
        return Err(GitError::InvalidArgument("invalid owner".to_string()));
    }
    if owner == ID_OWNER && !is_repository_id(name) {
        return Err(GitError::InvalidArgument("invalid name".to_string()));
    }
    Ok(())
}

/// Configuration for git storage paths
#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Base path for all repositories
    pub base_path: PathBuf,
    /// Maximum repository size in bytes
    pub max_repo_size: u64,
    /// Default branch name for new repositories
    pub default_branch: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            base_path: PathBuf::from("/var/lib/arbor-git"),
            max_repo_size: 1024 * 1024 * 1024, // 1GB
            default_branch: "main".to_string(),
        }
    }
}

impl StorageConfig {
    pub fn from_env() -> Self {
        Self {
            base_path: std::env::var("STORAGE_PATH")
                .map_or_else(|_| PathBuf::from("/var/lib/arbor-git"), PathBuf::from),
            max_repo_size: std::env::var("GIT_MAX_REPO_SIZE")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(1024 * 1024 * 1024),
            default_branch: std::env::var("GIT_DEFAULT_BRANCH")
                .unwrap_or_else(|_| "main".to_string()),
        }
    }

    /// Get the path for a repository, `{base}/{owner}/{name}.git`
    ///
    /// Refused with [`GitError::InvalidArgument`] unless both the owner and the
    /// name pass [`check_repository`], so no caller can reach a path outside
    /// its owner's directory, another owner's repositories, or the base itself
    pub fn repo_path(&self, owner: &str, name: &str) -> Result<PathBuf> {
        check_repository(owner, name)?;

        let owner_dir = self.base_path.join(owner);
        let path = owner_dir.join(format!("{name}.git"));

        // Belt and braces: a single plain segment always stays put, but never
        // hand back a path that left its owner's directory under the base
        if !owner_dir.starts_with(&self.base_path)
            || owner_dir.parent() != Some(self.base_path.as_path())
            || path.parent() != Some(owner_dir.as_path())
        {
            return Err(GitError::InvalidArgument(
                "invalid repository path".to_string(),
            ));
        }

        Ok(path)
    }

    /// Directory holding the pre-receive credential-boundary hook. Kept outside
    /// the per-owner repository tree (owners are usernames, never `.arbor-hooks`).
    pub fn hooks_dir(&self) -> PathBuf {
        self.base_path.join(HOOKS_DIR)
    }

    /// Write the pre-receive hook that re-invokes this binary as the push
    /// credential boundary, and return its directory. Idempotent; called at boot.
    /// The script execs `$ARBOR_GIT_BIN __pre-receive`, which git runs before
    /// applying any ref update on a confined push (see the `receive_pack` handler).
    pub fn ensure_pre_receive_hook(&self) -> std::io::Result<PathBuf> {
        let dir = self.hooks_dir();
        std::fs::create_dir_all(&dir)?;
        let hook = dir.join("pre-receive");
        std::fs::write(&hook, "#!/bin/sh\nexec \"$ARBOR_GIT_BIN\" __pre-receive\n")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755))?;
        }
        Ok(dir)
    }
}

/// Open a repository using gitoxide
pub fn open_repo(path: &Path) -> Result<gix::Repository> {
    gix::open(path).map_err(GitError::from)
}

/// Open a repository by owner/name
pub fn open_repo_by_name(
    config: &StorageConfig,
    owner: &str,
    name: &str,
) -> Result<gix::Repository> {
    let path = config.repo_path(owner, name)?;
    if !path.exists() {
        return Err(GitError::RepositoryNotFound {
            owner: owner.to_string(),
            name: name.to_string(),
        });
    }
    open_repo(&path)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Owners and names that must never be joined onto the storage base
    const UNSAFE: &[&str] = &[
        "", ".", "..", "../x", "x/..", "a/b", "/abs", "/", "a\\b", "..\\x", "nul\0x",
    ];

    fn config() -> StorageConfig {
        StorageConfig {
            base_path: PathBuf::from("/srv/git"),
            ..Default::default()
        }
    }

    #[test]
    fn repo_path_is_the_bare_directory_under_its_owner() {
        let path = config().repo_path("alice", "site").unwrap();
        assert_eq!(path, PathBuf::from("/srv/git/alice/site.git"));

        // Usernames can be email addresses, and names may carry dots
        let path = config().repo_path("a.b@example.com", "my.site").unwrap();
        assert_eq!(path, PathBuf::from("/srv/git/a.b@example.com/my.site.git"));
    }

    #[test]
    fn repo_path_refuses_owners_and_names_that_are_not_one_plain_segment() {
        for bad in UNSAFE {
            assert!(
                matches!(
                    config().repo_path(bad, "site"),
                    Err(GitError::InvalidArgument(_))
                ),
                "owner {bad:?} should be refused"
            );
            assert!(
                matches!(
                    config().repo_path("alice", bad),
                    Err(GitError::InvalidArgument(_))
                ),
                "name {bad:?} should be refused"
            );
        }
    }

    #[test]
    fn repo_path_refuses_the_hooks_directory_as_an_owner() {
        assert!(matches!(
            config().repo_path(HOOKS_DIR, "pre-receive"),
            Err(GitError::InvalidArgument(_))
        ));
    }

    #[test]
    fn repo_path_takes_only_canonical_uuids_under_the_id_owner() {
        let id = "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4e";
        assert_eq!(
            config().repo_path(ID_OWNER, id).unwrap(),
            PathBuf::from(format!("/srv/git/_id/{id}.git"))
        );

        for bad in [
            "site",
            "0199F3A2-7C1E-7B52-9D3E-5F8A1B2C3D4E",
            "0199f3a27c1e7b529d3e5f8a1b2c3d4e",
            "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4",
            "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4e.git",
            "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4g",
            "0199f3a2-7c1e-7b52-9d3e/5f8a1b2c3d4e",
            "..",
        ] {
            assert!(
                matches!(
                    config().repo_path(ID_OWNER, bad),
                    Err(GitError::InvalidArgument(_))
                ),
                "name {bad:?} should be refused"
            );
        }

        // A repository of someone else may still be named like an id
        assert!(config().repo_path("alice", id).is_ok());
    }

    #[test]
    fn opening_a_traversal_path_is_refused_before_touching_disk() {
        assert!(matches!(
            open_repo_by_name(&config(), "..", "etc"),
            Err(GitError::InvalidArgument(_))
        ));
    }
}
