use std::fs;
use std::path::Path;
use tracing::{info, instrument};

use super::{GitError, ID_OWNER, Result, StorageConfig};

/// What moving a repository between its owner path and its id path did, or
/// would do
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveOutcome {
    /// The directory moved
    Moved,
    /// Only the target exists: an earlier move already did it
    AlreadyMoved,
    /// Neither path exists
    SourceMissing,
    /// Both paths exist, so nothing was touched
    BothExist,
    /// Git is still tidying the repository in the background
    Busy,
}

pub struct RepositoryService {
    config: StorageConfig,
}

impl RepositoryService {
    pub const fn new(config: StorageConfig) -> Self {
        Self { config }
    }

    /// Initialize a new bare repository
    #[instrument(skip(self))]
    pub fn init(&self, owner: &str, name: &str, default_branch: Option<&str>) -> Result<String> {
        let path = self.config.repo_path(owner, name)?;

        if path.exists() {
            return Err(GitError::RepositoryExists {
                owner: owner.to_string(),
                name: name.to_string(),
            });
        }

        // Create parent directories
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        // Initialize bare repository with gitoxide
        let branch = default_branch.unwrap_or(&self.config.default_branch);

        let _repo = gix::init_bare(&path).map_err(|e| GitError::Gix(e.to_string()))?;

        // Set default branch in HEAD
        let head_path = path.join("HEAD");
        fs::write(&head_path, format!("ref: refs/heads/{branch}\n"))?;

        // Keep a reflog for every ref update, so a bad update (a force-push, a
        // deleted branch) stays recoverable. Bare repositories default to none
        if let Err(e) = enable_reflogs(&path) {
            let _ = fs::remove_dir_all(&path);
            return Err(e);
        }

        info!(path = %path.display(), branch = branch, "Initialized bare repository");

        Ok(path.to_string_lossy().to_string())
    }

    /// Check if a repository exists
    pub fn exists(&self, owner: &str, name: &str) -> bool {
        self.config
            .repo_path(owner, name)
            .is_ok_and(|path| path.exists() && path.join("HEAD").exists())
    }

    /// Rename a repository within an owner by moving its bare directory.
    ///
    /// Guarded: a no-op when the name is unchanged, and refused (Ok(false)) when
    /// the source is missing or the target already exists, so a rename never
    /// clobbers another repository.
    pub fn rename(&self, owner: &str, old_name: &str, new_name: &str) -> Result<bool> {
        self.relocate(owner, old_name, owner, new_name)
    }

    /// Move a repository to another owner path (and name), as when it is
    /// transferred to another organization and a new owner. The bare
    /// directory moves as-is, so every ref, object and its history comes
    /// along. Guarded like [`Self::rename`]: a no-op when nothing changes, and
    /// refused (Ok(false)) when the source is missing or the target exists
    pub fn relocate(
        &self,
        owner: &str,
        name: &str,
        new_owner: &str,
        new_name: &str,
    ) -> Result<bool> {
        let old_path = self.config.repo_path(owner, name)?;
        let new_path = self.config.repo_path(new_owner, new_name)?;

        if owner == new_owner && name == new_name {
            return Ok(true);
        }

        if !old_path.exists() || new_path.exists() {
            return Ok(false);
        }

        if let Some(parent) = new_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(&old_path, &new_path)?;
        info!(from = %old_path.display(), to = %new_path.display(), "Moved repository");

        if owner != new_owner {
            remove_emptied_owner(owner, &old_path)?;
        }

        Ok(true)
    }

    /// Move a repository between the path of its owner and the path of its id.
    ///
    /// Exactly one side must be under [`ID_OWNER`], so this can never pass a
    /// repository from one owner to another. Safe to repeat, and refuses rather
    /// than guesses: with both paths present neither is touched. `dry_run`
    /// answers without changing anything
    #[instrument(skip(self))]
    pub fn move_storage(
        &self,
        from: (&str, &str),
        to: (&str, &str),
        dry_run: bool,
    ) -> Result<MoveOutcome> {
        if (from.0 == ID_OWNER) == (to.0 == ID_OWNER) {
            return Err(GitError::InvalidArgument(
                "a move goes between an owner path and an id path".to_string(),
            ));
        }
        let source = self.config.repo_path(from.0, from.1)?;
        let target = self.config.repo_path(to.0, to.1)?;

        // An unreadable path is an error, never "absent"
        match (source.try_exists()?, target.try_exists()?) {
            (false, false) => return Ok(MoveOutcome::SourceMissing),
            (false, true) => return Ok(MoveOutcome::AlreadyMoved),
            (true, true) => return Ok(MoveOutcome::BothExist),
            (true, false) => {}
        }
        if is_being_tidied(&source) {
            return Ok(MoveOutcome::Busy);
        }
        if dry_run {
            return Ok(MoveOutcome::Moved);
        }

        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(&source, &target)?;
        // On disk before the caller records the new path
        for dir in [
            target.parent(),
            source.parent(),
            Some(&*self.config.base_path),
        ]
        .into_iter()
        .flatten()
        {
            fs::File::open(dir)?.sync_all()?;
        }
        info!(from = %source.display(), to = %target.display(), "Moved repository storage");
        remove_emptied_owner(from.0, &source)?;

        Ok(MoveOutcome::Moved)
    }

    /// Delete a repository
    pub fn delete(&self, owner: &str, name: &str) -> Result<bool> {
        let path = self.config.repo_path(owner, name)?;

        if !path.exists() {
            return Ok(false);
        }

        fs::remove_dir_all(&path)?;
        info!(path = %path.display(), "Deleted repository");

        remove_emptied_owner(owner, &path)?;

        Ok(true)
    }

    /// On-disk size of a repository in bytes (every file under its bare
    /// directory), the figure storage limits are measured against
    pub fn size(&self, owner: &str, name: &str) -> Result<u64> {
        let path = self.config.repo_path(owner, name)?;

        if !path.exists() {
            return Err(GitError::RepositoryNotFound {
                owner: owner.to_string(),
                name: name.to_string(),
            });
        }

        calculate_dir_size(&path)
    }

    /// Get repository info
    #[instrument(skip(self))]
    pub fn get_info(&self, owner: &str, name: &str) -> Result<RepositoryInfo> {
        let path = self.config.repo_path(owner, name)?;

        if !path.exists() {
            return Err(GitError::RepositoryNotFound {
                owner: owner.to_string(),
                name: name.to_string(),
            });
        }

        let repo = super::open_repo(&path)?;

        // Get HEAD reference
        let head_oid = repo.head_id().ok().map(|id| id.to_string());

        // Get default branch from HEAD
        let default_branch = repo.head_ref().ok().flatten().map_or_else(
            || self.config.default_branch.clone(),
            |r| r.name().shorten().to_string(),
        );

        // Count branches
        let branch_count = repo.references().ok().map_or(0, |refs| {
            refs.local_branches().ok().map_or(0, Iterator::count)
        }) as u32;

        // Count tags
        let tag_count =
            repo.references()
                .ok()
                .map_or(0, |refs| refs.tags().ok().map_or(0, Iterator::count)) as u32;

        // Calculate size
        let size_bytes = calculate_dir_size(&path)?;

        // Count commits (approximation - count objects)
        let commit_count = count_commits(&repo);

        Ok(RepositoryInfo {
            owner: owner.to_string(),
            name: name.to_string(),
            default_branch,
            size_bytes,
            commit_count,
            branch_count,
            tag_count,
            head_oid,
        })
    }
}

#[derive(Debug, Clone)]
pub struct RepositoryInfo {
    pub owner: String,
    pub name: String,
    pub default_branch: String,
    pub size_bytes: u64,
    pub commit_count: u32,
    pub branch_count: u32,
    pub tag_count: u32,
    pub head_oid: Option<String>,
}

/// Remove the directory of an owner whose last repository just left it. The id
/// directory stays: it belongs to every repository, and one may be arriving
fn remove_emptied_owner(owner: &str, repo_path: &Path) -> Result<()> {
    if owner != ID_OWNER
        && let Some(parent) = repo_path.parent()
        && parent.read_dir()?.next().is_none()
    {
        let _ = fs::remove_dir(parent);
    }
    Ok(())
}

/// Whether git is still collecting garbage in a repository. It can carry on in
/// the background after the push that started it, recording its process id
fn is_being_tidied(repo_path: &Path) -> bool {
    fs::read_to_string(repo_path.join("gc.pid"))
        .ok()
        .and_then(|lock| lock.split_whitespace().next()?.parse::<u32>().ok())
        .and_then(|pid| fs::read_to_string(format!("/proc/{pid}/comm")).ok())
        .is_some_and(|command| command.starts_with("git"))
}

/// Set `core.logAllRefUpdates=always` on a bare repository
fn enable_reflogs(path: &Path) -> Result<()> {
    let out = std::process::Command::new("git")
        .arg("--git-dir")
        .arg(path)
        .args(["config", "core.logAllRefUpdates", "always"])
        .output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(GitError::Internal("failed to enable reflogs".to_string()))
    }
}

fn calculate_dir_size(path: &Path) -> Result<u64> {
    let mut size = 0;

    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;

        if metadata.is_dir() {
            size += calculate_dir_size(&entry.path())?;
        } else {
            size += metadata.len();
        }
    }

    Ok(size)
}

fn count_commits(repo: &gix::Repository) -> u32 {
    // Try to count commits by traversing from HEAD
    let Ok(head) = repo.head_id() else {
        return 0;
    };

    let walk = repo.rev_walk([head]);

    walk.all().map_or(0, |iter| iter.count() as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_init_and_exists() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            base_path: temp.path().to_path_buf(),
            ..Default::default()
        };

        let service = RepositoryService::new(config);

        assert!(!service.exists("testowner", "testrepo"));

        let path = service.init("testowner", "testrepo", Some("main")).unwrap();
        assert!(Path::new(&path).exists());
        assert!(service.exists("testowner", "testrepo"));

        // New repositories keep reflogs
        let value = std::process::Command::new("git")
            .env_remove("GIT_DIR")
            .args(["--git-dir", &path, "config", "core.logAllRefUpdates"])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&value.stdout).trim(), "always");
    }

    #[test]
    fn relocate_moves_a_repository_to_another_owner_with_its_history() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            base_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        let service = RepositoryService::new(config);
        service.init("alice", "site", Some("master")).unwrap();
        // A marker standing in for the repository's objects and refs
        let marker = temp.path().join("alice/site.git/refs/heads/master");
        fs::write(&marker, "0123456789abcdef0123456789abcdef01234567\n").unwrap();

        assert!(service.relocate("alice", "site", "bob", "site").unwrap());
        assert!(!service.exists("alice", "site"));
        assert!(service.exists("bob", "site"));
        assert!(temp.path().join("bob/site.git/refs/heads/master").exists());
        // The emptied owner directory is gone
        assert!(!temp.path().join("alice").exists());
    }

    #[test]
    fn relocate_never_clobbers_or_invents_a_repository() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            base_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        let service = RepositoryService::new(config);
        service.init("alice", "site", None).unwrap();
        service.init("bob", "site", None).unwrap();

        assert!(!service.relocate("alice", "site", "bob", "site").unwrap());
        assert!(service.exists("alice", "site"));
        assert!(
            !service
                .relocate("carol", "missing", "bob", "other")
                .unwrap()
        );
        // Unchanged is a no-op
        assert!(service.relocate("alice", "site", "alice", "site").unwrap());
    }

    #[test]
    fn size_counts_every_file_and_refuses_a_missing_repository() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            base_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        let service = RepositoryService::new(config);
        service.init("alice", "site", None).unwrap();

        let before = service.size("alice", "site").unwrap();
        assert!(before > 0);
        // A 1 KiB object grows the measured size by exactly its length
        fs::write(temp.path().join("alice/site.git/objects/blob"), [0u8; 1024]).unwrap();
        assert_eq!(service.size("alice", "site").unwrap(), before + 1024);

        assert!(matches!(
            service.size("alice", "missing"),
            Err(GitError::RepositoryNotFound { .. })
        ));
    }

    #[test]
    fn test_delete() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            base_path: temp.path().to_path_buf(),
            ..Default::default()
        };

        let service = RepositoryService::new(config);
        service.init("testowner", "testrepo", None).unwrap();

        assert!(service.delete("testowner", "testrepo").unwrap());
        assert!(!service.exists("testowner", "testrepo"));
    }

    /// A storage base holding two owners' repositories, plus a file beside the
    /// base that a traversal would reach
    fn two_owners() -> (tempfile::TempDir, RepositoryService) {
        let temp = tempdir().unwrap();
        let base = temp.path().join("repos");
        let service = RepositoryService::new(StorageConfig {
            base_path: base,
            ..Default::default()
        });
        service.init("alice", "site", Some("main")).unwrap();
        service.init("bob", "site", Some("main")).unwrap();
        fs::write(temp.path().join("outside.git"), "keep").unwrap();
        (temp, service)
    }

    fn assert_untouched(temp: &Path, service: &RepositoryService) {
        assert!(service.exists("alice", "site"));
        assert!(service.exists("bob", "site"));
        assert!(temp.join("outside.git").exists());
    }

    #[test]
    fn delete_never_reaches_outside_the_owner_directory() {
        let (temp, service) = two_owners();

        for (owner, name) in [
            ("alice", "../bob/site"),
            ("alice/../bob", "site"),
            ("..", "outside"),
            ("alice", ".."),
            ("", "site"),
            ("alice", ""),
            ("/", "tmp"),
            ("alice", "..\\bob"),
        ] {
            assert!(
                matches!(
                    service.delete(owner, name),
                    Err(GitError::InvalidArgument(_))
                ),
                "delete({owner:?}, {name:?}) should be refused"
            );
            assert_untouched(temp.path(), &service);
        }

        // A plain delete still works and leaves the neighbor alone
        assert!(service.delete("alice", "site").unwrap());
        assert!(!service.exists("alice", "site"));
        assert!(service.exists("bob", "site"));
    }

    #[test]
    fn init_rename_relocate_and_size_refuse_traversal_paths() {
        let (temp, service) = two_owners();

        assert!(matches!(
            service.init("..", "escape", None),
            Err(GitError::InvalidArgument(_))
        ));
        assert!(!temp.path().join("escape.git").exists());

        assert!(matches!(
            service.rename("alice", "site", "../../escape"),
            Err(GitError::InvalidArgument(_))
        ));
        assert!(matches!(
            service.relocate("alice", "site", "../bob", "site"),
            Err(GitError::InvalidArgument(_))
        ));
        assert!(matches!(
            service.relocate("../bob", "site", "alice", "taken"),
            Err(GitError::InvalidArgument(_))
        ));
        // Not even the no-op shortcut accepts an unsafe path
        assert!(matches!(
            service.relocate("..", "x", "..", "x"),
            Err(GitError::InvalidArgument(_))
        ));
        assert!(matches!(
            service.size("alice", "../bob/site"),
            Err(GitError::InvalidArgument(_))
        ));
        assert!(!service.exists("alice", "../bob/site"));

        assert_untouched(temp.path(), &service);
    }
}
