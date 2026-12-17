//! End-to-end tests for `CommitFiles`, the RPC that writes one commit of file
//! changes onto a branch without a push.
//!
//! Each test builds a real bare repo with the git CLI, drives the RPC through
//! the gRPC service, and reads the result back with git, so the trees, modes
//! and refs checked here are what any git client would see.

use std::path::{Path, PathBuf};
use std::process::Command;

use arbor_git::StorageConfig;
use arbor_git::git::write::{
    MAX_COMMIT_FILE_BYTES, MAX_COMMIT_FILES, MAX_COMMIT_PATH_BYTES, MAX_COMMIT_TOTAL_BYTES,
    MAX_GRPC_MESSAGE_BYTES,
};
use arbor_git::grpc::GitServiceImpl;
use arbor_git::proto::git_service_server::GitService as _;
use arbor_git::proto::{
    CommitFileChange, CommitFilesRequest, CommitFilesResponse, GitSignature, RepositoryPath,
    commit_file_change::Change,
};
use tempfile::TempDir;
use tonic::{Code, Request, Status};

fn git(args: &[&str], cwd: Option<&Path>) -> std::process::Output {
    let mut cmd = Command::new("git");
    // A git hook (this crate's own pre-commit runs these tests) exports its
    // repository's GIT_* variables; never let them aim at the wrong repo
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
        .expect("git runs")
}

fn ok(args: &[&str], cwd: Option<&Path>) -> String {
    let out = git(args, cwd);
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A bare `o/r.git` whose `main` has a regular file, an executable, a file
/// alone in a nested directory, a symlink and a submodule
struct Fixture {
    storage: TempDir,
    bare: PathBuf,
    root: String,
    main: String,
}

impl Fixture {
    fn new() -> Self {
        let storage = tempfile::tempdir().unwrap();
        let bare = storage.path().join("o").join("r.git");
        let bare_s = bare.to_str().unwrap().to_string();
        ok(&["init", "-q", "--bare", "-b", "main", &bare_s], None);

        let work = tempfile::tempdir().unwrap();
        let w = work.path();
        ok(&["init", "-q", "-b", "main"], Some(w));
        std::fs::write(w.join("README.md"), "readme\n").unwrap();
        ok(&["add", "."], Some(w));
        ok(&["commit", "-q", "-m", "root"], Some(w));
        let root = ok(&["rev-parse", "HEAD"], Some(w));

        std::fs::create_dir_all(w.join("bin")).unwrap();
        std::fs::write(w.join("bin/run.sh"), "#!/bin/sh\n").unwrap();
        std::fs::create_dir_all(w.join("docs/guide")).unwrap();
        std::fs::write(w.join("docs/guide/a.md"), "a\n").unwrap();
        std::fs::write(w.join("docs/index.md"), "index\n").unwrap();
        std::fs::create_dir_all(w.join("dir")).unwrap();
        std::fs::write(w.join("dir/one.txt"), "one\n").unwrap();
        std::fs::write(w.join("dir/two.txt"), "two\n").unwrap();
        ok(&["add", "."], Some(w));
        ok(&["update-index", "--chmod=+x", "bin/run.sh"], Some(w));
        // A symlink and a submodule, recorded straight into the index
        let scratch = tempfile::tempdir().unwrap();
        let link_target = scratch.path().join("target");
        std::fs::write(&link_target, "README.md").unwrap();
        let target = ok(
            &["hash-object", "-w", link_target.to_str().unwrap()],
            Some(w),
        );
        ok(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("120000,{target},link"),
            ],
            Some(w),
        );
        ok(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("160000,{root},sub"),
            ],
            Some(w),
        );
        ok(&["commit", "-q", "-m", "tree"], Some(w));
        let main = ok(&["rev-parse", "HEAD"], Some(w));
        ok(&["push", "-q", &bare_s, "main:main"], Some(w));

        Self {
            storage,
            bare,
            root,
            main,
        }
    }

    fn service(&self) -> GitServiceImpl {
        GitServiceImpl::new(StorageConfig {
            base_path: self.storage.path().to_path_buf(),
            ..Default::default()
        })
    }

    fn git(&self, args: &[&str]) -> String {
        let mut full = vec!["--git-dir", self.bare.to_str().unwrap()];
        full.extend_from_slice(args);
        ok(&full, None)
    }

    fn refs(&self) -> String {
        self.git(&["for-each-ref"])
    }

    /// The mode of `path` in `rev`, or `None` when the path is absent
    fn mode(&self, rev: &str, path: &str) -> Option<String> {
        let out = self.git(&["ls-tree", rev, "--", path]);
        out.split_whitespace().next().map(str::to_string)
    }

    fn cat(&self, rev: &str, path: &str) -> String {
        self.git(&["cat-file", "-p", &format!("{rev}:{path}")])
    }
}

fn write(path: &str, content: &[u8]) -> CommitFileChange {
    CommitFileChange {
        path: path.to_string(),
        change: Some(Change::Content(content.to_vec())),
    }
}

fn delete(path: &str) -> CommitFileChange {
    CommitFileChange {
        path: path.to_string(),
        change: Some(Change::Delete(true)),
    }
}

fn request(
    branch: &str,
    parent: &str,
    expected: Option<&str>,
    files: Vec<CommitFileChange>,
) -> CommitFilesRequest {
    CommitFilesRequest {
        repository: Some(RepositoryPath {
            owner: "o".to_string(),
            name: "r".to_string(),
        }),
        branch: branch.to_string(),
        parent_oid: parent.to_string(),
        expected_ref_oid: expected.map(str::to_string),
        message: "Write files\n\nWith a body".to_string(),
        author: Some(GitSignature {
            name: "Ada".to_string(),
            email: "ada@example.com".to_string(),
            timestamp: 1_704_067_200,
            offset_minutes: 60,
        }),
        files,
    }
}

async fn commit(
    svc: &GitServiceImpl,
    req: CommitFilesRequest,
) -> Result<CommitFilesResponse, Status> {
    svc.commit_files(Request::new(req))
        .await
        .map(tonic::Response::into_inner)
}

#[tokio::test]
async fn creates_a_branch_with_a_commit() {
    let f = Fixture::new();
    let svc = f.service();

    let res = commit(
        &svc,
        request(
            "feature/new",
            &f.main,
            None,
            vec![write("new.txt", b"hello\n")],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    assert_eq!(res.commit_oid.len(), 40);
    assert_eq!(
        f.git(&["rev-parse", "refs/heads/feature/new"]),
        res.commit_oid
    );

    // Built on the parent's tree: the new file plus everything already there
    assert_eq!(f.cat(&res.commit_oid, "new.txt"), "hello");
    assert_eq!(f.cat(&res.commit_oid, "README.md"), "readme");
    assert_eq!(f.mode(&res.commit_oid, "new.txt").unwrap(), "100644");
    assert_eq!(
        f.git(&["rev-parse", &format!("{}^", res.commit_oid)]),
        f.main
    );
    assert_eq!(
        f.git(&[
            "log",
            "-1",
            "--format=%an <%ae> %at %ai|%cn <%ce>|%B",
            &res.commit_oid
        ]),
        "Ada <ada@example.com> 1704067200 2024-01-01 01:00:00 +0100|Ada <ada@example.com>|Write files\n\nWith a body"
    );
    // The object graph is sound
    f.git(&["fsck", "--strict"]);
    // main is untouched
    assert_eq!(f.git(&["rev-parse", "refs/heads/main"]), f.main);
}

#[tokio::test]
async fn updates_a_branch_at_the_expected_commit() {
    let f = Fixture::new();
    let svc = f.service();
    // The compare-and-swap also holds for a branch that lives only in packed-refs
    f.git(&["pack-refs", "--all"]);

    let first = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![write("README.md", b"v2\n")],
        ),
    )
    .await
    .unwrap();
    assert_eq!(first.status, "committed");
    assert_eq!(f.git(&["rev-parse", "refs/heads/main"]), first.commit_oid);
    assert_eq!(f.cat("main", "README.md"), "v2");

    let second = commit(
        &svc,
        request(
            "main",
            &first.commit_oid,
            Some(&first.commit_oid),
            vec![write("README.md", b"v3\n")],
        ),
    )
    .await
    .unwrap();
    assert_eq!(second.status, "committed");
    assert_eq!(f.git(&["rev-parse", "refs/heads/main"]), second.commit_oid);
    assert_eq!(f.cat("main", "README.md"), "v3");
}

#[tokio::test]
async fn a_moved_or_vanished_branch_is_refused_untouched() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();

    // The caller last saw main at its root, but it has moved on
    let res = commit(
        &svc,
        request("main", &f.root, Some(&f.root), vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "ref-moved");
    assert_eq!(res.commit_oid, "");

    // An update to a branch that does not exist
    let res = commit(
        &svc,
        request("gone", &f.main, Some(&f.main), vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "ref-moved");
    assert_eq!(res.commit_oid, "");

    assert_eq!(f.refs(), refs_before);
}

#[tokio::test]
async fn creating_an_existing_branch_is_refused_untouched() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();

    let res = commit(
        &svc,
        request("main", &f.main, None, vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "ref-exists");
    assert_eq!(res.commit_oid, "");
    assert_eq!(f.refs(), refs_before);
}

#[tokio::test]
async fn nested_paths_create_their_directories() {
    let f = Fixture::new();
    let svc = f.service();

    let res = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![
                write("a/b/c/d.txt", b"deep\n"),
                write("docs/guide/b.md", b"b\n"),
            ],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    assert_eq!(f.cat("main", "a/b/c/d.txt"), "deep");
    assert_eq!(f.cat("main", "docs/guide/b.md"), "b");
    assert_eq!(f.cat("main", "docs/guide/a.md"), "a");
    f.git(&["fsck", "--strict"]);
}

#[tokio::test]
async fn deleting_files_prunes_directories_left_empty() {
    let f = Fixture::new();
    let svc = f.service();

    let res = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![delete("docs/guide/a.md"), delete("dir/one.txt")],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    // docs/guide held only a.md, so it is gone; docs keeps index.md
    assert_eq!(f.mode("main", "docs/guide"), None);
    assert_eq!(f.mode("main", "docs").unwrap(), "040000");
    assert_eq!(f.cat("main", "docs/index.md"), "index");
    assert_eq!(f.mode("main", "dir/one.txt"), None);
    assert_eq!(f.cat("main", "dir/two.txt"), "two");

    // Deleting the last file of a top-level directory drops it too
    let tip = f.git(&["rev-parse", "main"]);
    let res = commit(
        &svc,
        request("main", &tip, Some(&tip), vec![delete("bin/run.sh")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    assert_eq!(f.mode("main", "bin"), None);
    f.git(&["fsck", "--strict"]);
}

#[tokio::test]
async fn replacing_a_file_keeps_its_mode() {
    let f = Fixture::new();
    let svc = f.service();

    let res = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![
                write("bin/run.sh", b"#!/bin/sh\necho hi\n"),
                write("bin/new.sh", b"#!/bin/sh\n"),
                write("README.md", b"changed\n"),
            ],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    assert_eq!(f.mode("main", "bin/run.sh").unwrap(), "100755");
    assert_eq!(f.cat("main", "bin/run.sh"), "#!/bin/sh\necho hi");
    assert_eq!(f.mode("main", "bin/new.sh").unwrap(), "100644");
    assert_eq!(f.mode("main", "README.md").unwrap(), "100644");
}

#[tokio::test]
async fn changes_that_leave_the_tree_as_is_write_nothing() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();

    let res = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![
                write("README.md", b"readme\n"),
                write("dir/one.txt", b"one\n"),
            ],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "unchanged");
    assert_eq!(res.commit_oid, "");
    assert_eq!(f.refs(), refs_before);
}

#[tokio::test]
async fn an_update_must_build_on_the_expected_head() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();
    let objects_before = f.git(&["count-objects"]);

    // Building on the root while main sits at its child would rewrite main
    let err = commit(
        &svc,
        request(
            "main",
            &f.root,
            Some(&f.main),
            vec![write("only.txt", b"o")],
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(f.refs(), refs_before);
    assert_eq!(f.git(&["count-objects"]), objects_before);
}

#[tokio::test]
async fn a_refused_or_locked_commit_writes_no_object() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();
    let objects_before = f.git(&["count-objects"]);

    // Stale head, existing branch: refused before anything is built
    let res = commit(
        &svc,
        request("main", &f.root, Some(&f.root), vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "ref-moved");
    let res = commit(
        &svc,
        request("main", &f.main, None, vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "ref-exists");

    // Another writer holds the branch lock after the head check passed: the
    // staged objects are dropped with the transaction
    let lock = f.bare.join("refs/heads/main.lock");
    std::fs::write(&lock, "").unwrap();
    let err = commit(
        &svc,
        request(
            "main",
            &f.main,
            Some(&f.main),
            vec![write("x.txt", b"locked")],
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Aborted);
    std::fs::remove_file(&lock).unwrap();

    assert_eq!(f.refs(), refs_before);
    assert_eq!(f.git(&["count-objects"]), objects_before);
}

#[tokio::test]
async fn commits_past_the_concurrency_limit_are_refused() {
    let f = Fixture::new();
    let svc = GitServiceImpl::with_commit_limit(
        StorageConfig {
            base_path: f.storage.path().to_path_buf(),
            ..Default::default()
        },
        0,
    );

    let err = commit(
        &svc,
        request("main", &f.main, Some(&f.main), vec![write("x.txt", b"x")]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[tokio::test]
async fn concurrent_commits_to_one_repository_take_turns() {
    let f = Fixture::new();
    let svc = std::sync::Arc::new(f.service());

    let tasks: Vec<_> = (0..4)
        .map(|i| {
            let svc = svc.clone();
            let main = f.main.clone();
            tokio::spawn(async move {
                commit(
                    &svc,
                    request(
                        &format!("topic/{i}"),
                        &main,
                        None,
                        vec![write("x.txt", format!("{i}").as_bytes())],
                    ),
                )
                .await
                .unwrap()
                .status
            })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), "committed");
    }
    for i in 0..4 {
        assert_eq!(f.cat(&format!("topic/{i}"), "x.txt"), i.to_string());
    }
}

#[tokio::test]
async fn invalid_paths_and_conflicting_changes_are_refused() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();
    let objects_before = f.git(&["count-objects"]);

    let cases: Vec<(&str, Vec<CommitFileChange>)> = vec![
        ("dot-dot", vec![write("..", b"x")]),
        ("dot-dot inside", vec![write("a/../b", b"x")]),
        ("leading dot", vec![write("./a", b"x")]),
        ("empty component", vec![write("a//b", b"x")]),
        ("absolute", vec![write("/a", b"x")]),
        ("trailing slash", vec![write("a/", b"x")]),
        ("empty", vec![write("", b"x")]),
        (".git", vec![write(".git/config", b"x")]),
        (".GIT nested", vec![write("x/.GIT/y", b"x")]),
        ("backslash", vec![write("a\\b", b"x")]),
        ("nul", vec![write("a\0b", b"x")]),
        ("too long", vec![write(&"a".repeat(4097), b"x")]),
        ("duplicate", vec![write("dup.txt", b"x"), delete("dup.txt")]),
        (
            "file and its directory",
            vec![write("new", b"x"), write("new/inner", b"x")],
        ),
        ("delete missing", vec![delete("missing.txt")]),
        ("delete directory", vec![delete("docs")]),
        ("replace directory", vec![write("docs", b"x")]),
        ("replace symlink", vec![write("link", b"x")]),
        ("delete symlink", vec![delete("link")]),
        ("replace submodule", vec![write("sub", b"x")]),
        ("parent is a file", vec![write("README.md/x", b"x")]),
        ("parent is a symlink", vec![write("link/x", b"x")]),
        (
            "no change",
            vec![CommitFileChange {
                path: "a".to_string(),
                change: None,
            }],
        ),
        (
            "delete false",
            vec![CommitFileChange {
                path: "a".to_string(),
                change: Some(Change::Delete(false)),
            }],
        ),
    ];
    for (name, files) in cases {
        let err = commit(&svc, request("main", &f.main, Some(&f.main), files))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{name}: {err:?}");
    }

    // Nothing was written: no ref moved and no object landed
    assert_eq!(f.refs(), refs_before);
    assert_eq!(f.git(&["count-objects"]), objects_before);
}

#[tokio::test]
async fn request_caps_are_enforced() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();

    let many: Vec<_> = (0..101)
        .map(|i| write(&format!("f{i}.txt"), b"x"))
        .collect();
    let err = commit(&svc, request("main", &f.main, Some(&f.main), many))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = commit(&svc, request("main", &f.main, Some(&f.main), Vec::new()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Two full-size files: each within its cap, together over the total
    let heavy: Vec<_> = (0..2u8)
        .map(|i| write(&format!("big/{i}.bin"), &vec![i; MAX_COMMIT_FILE_BYTES]))
        .collect();
    let err = commit(&svc, request("main", &f.main, Some(&f.main), heavy))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let big = vec![0u8; MAX_COMMIT_FILE_BYTES + 1];
    let err = commit(
        &svc,
        request("main", &f.main, Some(&f.main), vec![write("big.bin", &big)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut empty_message = request("main", &f.main, Some(&f.main), vec![write("a", b"a")]);
    empty_message.message = " \n".to_string();
    let err = commit(&svc, empty_message).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut no_author = request("main", &f.main, Some(&f.main), vec![write("a", b"a")]);
    no_author.author = None;
    let err = commit(&svc, no_author).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut bad_author = request("main", &f.main, Some(&f.main), vec![write("a", b"a")]);
    bad_author.author.as_mut().unwrap().email = "a>b".to_string();
    let err = commit(&svc, bad_author).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    assert_eq!(f.refs(), refs_before);

    // Exactly at the caps is fine
    let at_cap: Vec<_> = (0..100)
        .map(|i| write(&format!("f{i}.txt"), b"x"))
        .collect();
    let res = commit(&svc, request("main", &f.main, Some(&f.main), at_cap))
        .await
        .unwrap();
    assert_eq!(res.status, "committed");
    let tip = f.git(&["rev-parse", "main"]);
    let res = commit(
        &svc,
        request(
            "main",
            &tip,
            Some(&tip),
            vec![write("max.bin", &vec![7u8; MAX_COMMIT_FILE_BYTES])],
        ),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "committed");
    assert_eq!(
        f.git(&["cat-file", "-s", "main:max.bin"]),
        MAX_COMMIT_FILE_BYTES.to_string()
    );
}

#[test]
fn caps_take_a_large_lockfile() {
    assert_eq!(MAX_COMMIT_FILE_BYTES, 16 * 1024 * 1024);
    assert_eq!(MAX_COMMIT_TOTAL_BYTES, 24 * 1024 * 1024);
}

#[tokio::test]
async fn bad_oids_branches_and_repositories_are_refused() {
    let f = Fixture::new();
    let svc = f.service();
    let refs_before = f.refs();
    let files = || vec![write("a.txt", b"a")];

    // A well-formed id the repository does not have
    let missing = "0123456789abcdef0123456789abcdef01234567";
    // (a new branch, so the fast-forward rule does not refuse it first)
    let err = commit(&svc, request("fresh", missing, None, files()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // An object that is not a commit
    let blob = f.git(&["rev-parse", "main:README.md"]);
    let err = commit(&svc, request("fresh", &blob, None, files()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    for parent in ["", "main", "abc", &f.main[..39]] {
        let err = commit(&svc, request("main", parent, Some(&f.main), files()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{parent:?}");
    }
    for expected in ["", "main", &f.main[..39]] {
        let err = commit(&svc, request("main", &f.main, Some(expected), files()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{expected:?}");
    }
    for branch in [
        "",
        "refs/heads/main",
        "HEAD",
        "-x",
        "a..b",
        "a b",
        "a.lock",
        "a/",
    ] {
        let err = commit(&svc, request(branch, &f.main, None, files()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{branch:?}");
    }

    let mut other_repo = request("main", &f.main, Some(&f.main), files());
    other_repo.repository.as_mut().unwrap().name = "nope".to_string();
    let err = commit(&svc, other_repo).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    assert_eq!(f.refs(), refs_before);
}

#[tokio::test]
async fn a_zero_timestamp_means_now() {
    let f = Fixture::new();
    let svc = f.service();
    let mut req = request("main", &f.main, Some(&f.main), vec![write("t.txt", b"t")]);
    req.author.as_mut().unwrap().timestamp = 0;
    req.author.as_mut().unwrap().offset_minutes = 0;

    let before = chrono::Utc::now().timestamp();
    let res = commit(&svc, req).await.unwrap();
    assert_eq!(res.status, "committed");
    let at: i64 = f
        .git(&["log", "-1", "--format=%at", &res.commit_oid])
        .parse()
        .unwrap();
    let ct: i64 = f
        .git(&["log", "-1", "--format=%ct", &res.commit_oid])
        .parse()
        .unwrap();
    assert!(at >= before && at <= chrono::Utc::now().timestamp());
    assert_eq!(at, ct);
}

/// Serve the real gRPC transport over `f`'s storage on a free local port
fn serve(f: &Fixture) -> (tokio::task::JoinHandle<()>, String) {
    let incoming =
        tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let storage = StorageConfig {
        base_path: f.storage.path().to_path_buf(),
        ..Default::default()
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(arbor_git::server::git_service(storage))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (server, format!("http://{addr}"))
}

#[tokio::test]
async fn the_largest_request_fits_the_message_limit() {
    let f = Fixture::new();
    let (server, url) = serve(&f);
    let mut client = arbor_git::proto::git_service_client::GitServiceClient::connect(url)
        .await
        .unwrap();

    // The most content a commit may carry, through the real transport: one
    // full-size file, every other file at the longest path allowed holding one
    // byte, and one holding the rest of the total
    let rest = MAX_COMMIT_TOTAL_BYTES - MAX_COMMIT_FILE_BYTES - (MAX_COMMIT_FILES - 2);
    let mut files = vec![
        write("big/lock.json", &vec![1u8; MAX_COMMIT_FILE_BYTES]),
        write("big/rest.bin", &vec![2u8; rest]),
    ];
    files.extend((2..MAX_COMMIT_FILES).map(|i| {
        let prefix = format!("long/{i}/");
        let path = format!(
            "{prefix}{}",
            "p".repeat(MAX_COMMIT_PATH_BYTES - prefix.len())
        );
        write(&path, b"x")
    }));
    let res = client
        .commit_files(request("main", &f.main, Some(&f.main), files))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(res.status, "committed");
    assert_eq!(
        f.git(&["cat-file", "-s", "main:big/lock.json"]),
        MAX_COMMIT_FILE_BYTES.to_string()
    );
    assert_eq!(
        f.git(&["cat-file", "-s", "main:big/rest.bin"]),
        rest.to_string()
    );

    server.abort();
}

#[tokio::test]
async fn a_request_over_the_message_limit_is_refused_untouched() {
    let f = Fixture::new();
    let (server, url) = serve(&f);
    let mut client = arbor_git::proto::git_service_client::GitServiceClient::connect(url)
        .await
        .unwrap();
    let refs_before = f.refs();

    // Three files that together pass the message limit: the transport refuses
    // the message before the service sees it
    let size = MAX_GRPC_MESSAGE_BYTES / 3 + 1;
    let files = (0..3u8)
        .map(|i| write(&format!("big/{i}.bin"), &vec![i; size]))
        .collect();
    let err = client
        .commit_files(request("main", &f.main, Some(&f.main), files))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);
    assert_eq!(f.refs(), refs_before);

    server.abort();
}
