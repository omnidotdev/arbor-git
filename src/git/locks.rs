//! Coordination between work inside a repository and moves of its directory

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

/// How long a move waits for the work already running in a repository
pub const MOVE_WAIT: Duration = Duration::from_secs(10);

/// Held while work runs inside a repository, so its directory stays put
pub type InUse = OwnedRwLockReadGuard<()>;

/// Held while a repository's directory moves
pub type Moving = Vec<OwnedRwLockWriteGuard<()>>;

/// One read/write lock per repository path.
///
/// A pack or a write holds its repository shared for as long as its git process
/// runs. A move holds both of its paths exclusively, so a directory is never
/// renamed underneath a running push. A waiting move goes ahead of work that
/// arrives after it, so a busy repository cannot hold it off forever
#[derive(Clone, Default)]
pub struct StorageLocks {
    locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
}

impl StorageLocks {
    fn lock_for(&self, key: String) -> Arc<RwLock<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        // Only locks someone holds or waits on matter: forget the rest
        locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        locks.entry(key).or_default().clone()
    }

    /// Keep a repository's directory in place until the guard is dropped
    pub async fn in_use(&self, owner: &str, name: &str) -> InUse {
        self.lock_for(format!("{owner}/{name}")).read_owned().await
    }

    /// Wait up to `wait` for both paths of a move to fall idle; `None` when
    /// work is still running in one of them
    pub async fn moving(
        &self,
        from: (&str, &str),
        to: (&str, &str),
        wait: Duration,
    ) -> Option<Moving> {
        let mut keys = [from, to].map(|(owner, name)| format!("{owner}/{name}"));
        // One order for every move, so two moves never wait on each other
        keys.sort_unstable();
        let [first, second] = keys;
        let same = first == second;

        tokio::time::timeout(wait, async {
            let mut guards = vec![self.lock_for(first).write_owned().await];
            if !same {
                guards.push(self.lock_for(second).write_owned().await);
            }
            guards
        })
        .await
        .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOON: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn a_move_waits_for_work_on_either_path() {
        let locks = StorageLocks::default();
        for busy in ["a", "b"] {
            let work = locks.in_use("alice", busy).await;
            assert!(
                locks
                    .moving(("alice", "a"), ("alice", "b"), SOON)
                    .await
                    .is_none()
            );
            drop(work);
            assert!(
                locks
                    .moving(("alice", "a"), ("alice", "b"), SOON)
                    .await
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn work_waits_for_a_move_and_other_repositories_do_not() {
        let locks = StorageLocks::default();
        let moving = locks
            .moving(("alice", "a"), ("alice", "b"), SOON)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(SOON, locks.in_use("alice", "a"))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(SOON, locks.in_use("alice", "c"))
                .await
                .is_ok()
        );
        drop(moving);
        assert!(
            tokio::time::timeout(SOON, locks.in_use("alice", "a"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_move_onto_itself_does_not_wait_on_itself() {
        let locks = StorageLocks::default();
        assert!(
            locks
                .moving(("alice", "a"), ("alice", "a"), SOON)
                .await
                .is_some()
        );
    }
}
