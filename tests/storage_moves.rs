//! End-to-end tests for `MoveRepositoryStorage`, over a real gRPC connection
//! and real git repositories, including moves requested while a push runs

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use arbor_git::StorageConfig;
use arbor_git::grpc::GitServiceImpl;
use arbor_git::proto::git_service_client::GitServiceClient;
use arbor_git::proto::git_service_server::GitServiceServer;
use arbor_git::proto::receive_pack_request::Request as Push;
use arbor_git::proto::{
    DeleteRepositoryRequest, InitRepositoryRequest, MoveRepositoryStorageOutcome as Outcome,
    MoveRepositoryStorageRequest, ReceivePackInit, ReceivePackRequest, ReceivePackResponse,
    RenameRepositoryRequest, RepositoryPath, ResolveRefRequest,
};
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Server, server::TcpIncoming};
use tonic::{Code, Status, Streaming};

const ID: &str = "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4e";
const OTHER_ID: &str = "0199f3a2-7c1e-7b52-9d3e-5f8a1b2c3d4f";

fn git_command(args: &[&str]) -> Command {
    let mut cmd = Command::new("git");
    // A git hook (this crate's own pre-commit runs these tests) exports its
    // repository's GIT_* variables; never let them aim at the wrong repo
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_WORK_TREE")
        .args(args)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@t")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@t");
    cmd
}

fn git(args: &[&str]) -> String {
    let out = git_command(args).output().expect("git runs");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn path(owner: &str, name: &str) -> RepositoryPath {
    RepositoryPath {
        owner: owner.to_string(),
        name: name.to_string(),
    }
}

/// A served storage root holding `alice/site.git` with one pushed commit, and
/// the work tree it came from
struct Fixture {
    storage: TempDir,
    work: TempDir,
    client: GitServiceClient<Channel>,
}

impl Fixture {
    /// Serve a fresh root whose moves wait up to `move_wait` for running work
    async fn serve(move_wait: Duration) -> Self {
        let storage = tempfile::tempdir().unwrap();
        let service = GitServiceImpl::new(StorageConfig {
            base_path: storage.path().to_path_buf(),
            ..Default::default()
        })
        .with_move_wait(move_wait);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            Server::builder()
                .add_service(GitServiceServer::new(service))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        let mut client = GitServiceClient::connect(address).await.unwrap();
        client
            .init_repository(InitRepositoryRequest {
                repository: Some(path("alice", "site")),
                default_branch: "main".to_string(),
            })
            .await
            .unwrap();

        let work = tempfile::tempdir().unwrap();
        git(&["init", "-q", "-b", "main", work.path().to_str().unwrap()]);
        let fixture = Self {
            storage,
            work,
            client,
        };
        fixture.commit("first");
        let bare = fixture.bare("alice", "site");
        fixture.in_work(&["push", "-q", bare.to_str().unwrap(), "main:main"]);
        fixture
    }

    fn bare(&self, owner: &str, name: &str) -> PathBuf {
        self.storage.path().join(owner).join(format!("{name}.git"))
    }

    fn in_work(&self, args: &[&str]) -> String {
        let mut all = vec!["-C", self.work.path().to_str().unwrap()];
        all.extend(args);
        git(&all)
    }

    fn commit(&self, content: &str) -> String {
        std::fs::write(self.work.path().join("f.txt"), content).unwrap();
        self.in_work(&["add", "."]);
        self.in_work(&["commit", "-q", "-m", content]);
        self.in_work(&["rev-parse", "HEAD"])
    }

    async fn move_storage(
        &self,
        from: RepositoryPath,
        to: RepositoryPath,
        dry_run: bool,
    ) -> Result<Outcome, Status> {
        self.client
            .clone()
            .move_repository_storage(MoveRepositoryStorageRequest {
                from: Some(from),
                to: Some(to),
                dry_run,
            })
            .await
            .map(|response| response.into_inner().outcome())
    }

    async fn to_id(&self) -> Outcome {
        self.move_storage(path("alice", "site"), path("_id", ID), false)
            .await
            .unwrap()
    }

    /// Start pushing `main` from `old` to `new`, stopping short of the end
    /// of the pack so git keeps waiting for it
    async fn start_push(&self, old: &str, new: &str) -> StartedPush {
        let command = format!("{old} {new} refs/heads/main\0report-status");
        let mut body = format!("{:04x}{command}0000", command.len() + 4).into_bytes();
        let mut packer = git_command(&[
            "-C",
            self.work.path().to_str().unwrap(),
            "pack-objects",
            "--revs",
            "--stdout",
            "-q",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
        packer
            .stdin
            .take()
            .unwrap()
            .write_all(format!("{new}\n^{old}\n").as_bytes())
            .unwrap();
        body.extend(packer.wait_with_output().unwrap().stdout);
        let rest = body.split_off(body.len() - 30);

        let (tx, rx) = mpsc::channel(4);
        tx.send(ReceivePackRequest {
            request: Some(Push::Init(ReceivePackInit {
                repository: Some(path("alice", "site")),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
        tx.send(data(body)).await.unwrap();
        let answer = self
            .client
            .clone()
            .receive_pack(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        StartedPush { tx, rest, answer }
    }
}

struct StartedPush {
    tx: mpsc::Sender<ReceivePackRequest>,
    rest: Vec<u8>,
    answer: Streaming<ReceivePackResponse>,
}

impl StartedPush {
    /// Send the rest and return git's report
    async fn finish(mut self) -> String {
        self.tx.send(data(self.rest)).await.unwrap();
        drop(self.tx);
        let mut report = Vec::new();
        while let Some(chunk) = self.answer.message().await.unwrap() {
            report.extend(chunk.data);
        }
        String::from_utf8_lossy(&report).into_owned()
    }
}

const fn data(bytes: Vec<u8>) -> ReceivePackRequest {
    ReceivePackRequest {
        request: Some(Push::Data(bytes)),
    }
}

fn tip(bare: &Path) -> String {
    git(&[
        "--git-dir",
        bare.to_str().unwrap(),
        "rev-parse",
        "refs/heads/main",
    ])
}

#[tokio::test]
async fn a_move_carries_everything_and_can_be_repeated_and_undone() {
    let fixture = Fixture::serve(Duration::from_secs(5)).await;
    let (owned, keyed) = (fixture.bare("alice", "site"), fixture.bare("_id", ID));
    let before = tip(&owned);

    // A dry run answers the same and touches nothing
    let dry = fixture
        .move_storage(path("alice", "site"), path("_id", ID), true)
        .await
        .unwrap();
    assert_eq!(dry, Outcome::Moved);
    assert!(owned.exists() && !fixture.storage.path().join("_id").exists());

    assert_eq!(fixture.to_id().await, Outcome::Moved);
    assert!(!owned.exists());
    assert!(!fixture.storage.path().join("alice").exists());
    assert_eq!(tip(&keyed), before);
    git(&["--git-dir", keyed.to_str().unwrap(), "fsck", "--strict"]);
    let resolved = fixture
        .client
        .clone()
        .resolve_ref(ResolveRefRequest {
            repository: Some(path("_id", ID)),
            r#ref: "main".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(resolved.into_inner().oid, before);

    assert_eq!(fixture.to_id().await, Outcome::AlreadyMoved);

    // And back, leaving the shared id directory in place
    let back = fixture
        .move_storage(path("_id", ID), path("alice", "site"), false)
        .await
        .unwrap();
    assert_eq!(back, Outcome::Moved);
    assert_eq!(tip(&owned), before);
    assert!(fixture.storage.path().join("_id").exists());
}

#[tokio::test]
async fn a_move_refuses_both_paths_and_reports_neither() {
    let fixture = Fixture::serve(Duration::from_secs(5)).await;
    fixture
        .client
        .clone()
        .init_repository(InitRepositoryRequest {
            repository: Some(path("_id", ID)),
            default_branch: "main".to_string(),
        })
        .await
        .unwrap();
    let before = tip(&fixture.bare("alice", "site"));

    assert_eq!(fixture.to_id().await, Outcome::BothExist);
    assert_eq!(tip(&fixture.bare("alice", "site")), before);
    assert!(fixture.bare("_id", ID).exists());

    let missing = fixture
        .move_storage(path("alice", "gone"), path("_id", OTHER_ID), false)
        .await
        .unwrap();
    assert_eq!(missing, Outcome::SourceMissing);
}

#[tokio::test]
async fn a_move_only_goes_between_an_owner_path_and_an_id_path() {
    let fixture = Fixture::serve(Duration::from_secs(5)).await;

    for (from, to) in [
        // From one owner to another, or from one id to another
        (path("alice", "site"), path("bob", "site")),
        (path("_id", ID), path("_id", OTHER_ID)),
        // Not an id
        (path("alice", "site"), path("_id", "site")),
        (path("alice", "site"), path("_id", &ID.to_uppercase())),
        // Out of the owner's directory, or out of the root
        (path("alice", "site"), path("_id", "../alice/other")),
        (path("..", "site"), path("_id", ID)),
        (path("alice", "../alice/site"), path("_id", ID)),
        (path(".arbor-hooks", "site"), path("_id", ID)),
        (path("", "site"), path("_id", ID)),
    ] {
        let refused = fixture
            .move_storage(from.clone(), to.clone(), false)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{from:?} -> {to:?}");
    }
    assert!(fixture.bare("alice", "site").exists());

    // A plain rename never reaches an id path either
    for (from, new_owner, new_name) in [
        (path("alice", "site"), "_id", ID),
        (path("_id", ID), "", OTHER_ID),
        (path("_id", ID), "alice", "other"),
    ] {
        let refused = fixture
            .client
            .clone()
            .rename_repository(RenameRepositoryRequest {
                repository: Some(from),
                new_name: new_name.to_string(),
                new_owner: new_owner.to_string(),
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
    }
}

#[tokio::test]
async fn deleting_the_last_id_repository_keeps_the_id_directory() {
    let fixture = Fixture::serve(Duration::from_secs(5)).await;
    assert_eq!(fixture.to_id().await, Outcome::Moved);

    let deleted = fixture
        .client
        .clone()
        .delete_repository(DeleteRepositoryRequest {
            repository: Some(path("_id", ID)),
        })
        .await
        .unwrap();
    assert!(deleted.into_inner().deleted);
    assert!(!fixture.bare("_id", ID).exists());
    assert!(fixture.storage.path().join("_id").exists());
}

#[tokio::test]
async fn a_move_waits_for_a_running_push_and_takes_it_along() {
    let fixture = Fixture::serve(Duration::from_secs(20)).await;
    let old = tip(&fixture.bare("alice", "site"));
    let new = fixture.commit("second");
    let push = fixture.start_push(&old, &new).await;

    let moving = fixture.to_id();
    tokio::pin!(moving);
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut moving)
            .await
            .is_err(),
        "the move should wait for the push"
    );
    assert!(fixture.bare("alice", "site").exists());

    let report = push.finish().await;
    assert!(report.contains("ok refs/heads/main"), "{report}");
    assert_eq!(moving.await, Outcome::Moved);
    assert_eq!(tip(&fixture.bare("_id", ID)), new);
    assert!(!fixture.bare("alice", "site").exists());
}

#[tokio::test]
async fn a_push_that_outlasts_the_wait_leaves_the_repository_in_place() {
    let fixture = Fixture::serve(Duration::from_millis(300)).await;
    let old = tip(&fixture.bare("alice", "site"));
    let new = fixture.commit("second");
    let push = fixture.start_push(&old, &new).await;

    assert_eq!(fixture.to_id().await, Outcome::Busy);
    let renamed = fixture
        .client
        .clone()
        .rename_repository(RenameRepositoryRequest {
            repository: Some(path("alice", "site")),
            new_name: "renamed".to_string(),
            new_owner: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(renamed.code(), Code::Aborted);

    let report = push.finish().await;
    assert!(report.contains("ok refs/heads/main"), "{report}");
    assert_eq!(tip(&fixture.bare("alice", "site")), new);
    assert_eq!(fixture.to_id().await, Outcome::Moved);
}

#[tokio::test]
async fn an_abandoned_push_frees_the_repository_once_git_has_exited() {
    let fixture = Fixture::serve(Duration::from_secs(20)).await;
    let old = tip(&fixture.bare("alice", "site"));
    let new = fixture.commit("second");
    // The client goes away in the middle of its pack
    drop(fixture.start_push(&old, &new).await);

    assert_eq!(fixture.to_id().await, Outcome::Moved);
    assert_eq!(tip(&fixture.bare("_id", ID)), old);
    // Nothing recreates the old path afterwards
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!fixture.storage.path().join("alice").exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_repository_git_is_still_tidying_stays_in_place() {
    let fixture = Fixture::serve(Duration::from_secs(5)).await;
    let bare = fixture.bare("alice", "site");
    let mut background = git_command(&["--git-dir", bare.to_str().unwrap(), "cat-file", "--batch"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // An answer proves the process has become git
    background
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"HEAD\n")
        .unwrap();
    background
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut [0])
        .unwrap();
    std::fs::write(bare.join("gc.pid"), format!("{} host", background.id())).unwrap();
    assert_eq!(fixture.to_id().await, Outcome::Busy);

    // A record left behind by a process that is gone does not count
    drop(background.stdin.take());
    background.wait().unwrap();
    assert_eq!(fixture.to_id().await, Outcome::Moved);
}
