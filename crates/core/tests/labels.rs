mod common;

use common::TreeBuilder;
use drmanhattan_core::config::Config;
use drmanhattan_core::ingest::{self, IngestOptions, IngestReport};
use drmanhattan_core::labels::LabelPattern;
use drmanhattan_core::repo::Repo;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn setup() -> (TempDir, Repo, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = Repo::init(&tmp.path().join("r")).unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir(&src).unwrap();
    (tmp, repo, src)
}

fn tree(src: &Path) {
    let mut t = TreeBuilder::new(src);
    t.file(b"cat/a.jpg", b"aaa")
        .file(b"cat/sub/b.jpg", b"bbb")
        .file(b"dog/c.jpg", b"ccc")
        .file(b"README.txt", b"readme");
    t.finish();
}

fn ingest_with(repo: &Repo, src: &Path, labels: Option<&str>) -> IngestReport {
    let opts = IngestOptions {
        workers: 2,
        labels: labels.map(|p| LabelPattern::parse(p).unwrap()),
        ..IngestOptions::default()
    };
    ingest::run(repo, src, &opts).unwrap()
}

fn db(repo: &Repo) -> rusqlite::Connection {
    rusqlite::Connection::open(repo.catalog_path()).unwrap()
}

fn user_version(repo: &Repo) -> i64 {
    db(repo)
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap()
}

fn label_rows(repo: &Repo) -> Vec<(Vec<u8>, String, String)> {
    let conn = db(repo);
    let mut stmt = conn
        .prepare(
            "SELECT e.path, l.scheme, l.value FROM label l \
             JOIN entry e ON e.id = l.entry_id ORDER BY e.path",
        )
        .unwrap();
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    rows.map(|r| r.unwrap()).collect()
}

#[test]
fn ingest_with_labels_writes_rows() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let report = ingest_with(&repo, &src, Some("{class}/**"));
    assert_eq!(report.labelled_files, 3);
    assert!(report.label_not_utf8.is_empty());
    let want: Vec<(Vec<u8>, String, String)> = [
        ("cat/a.jpg", "cat"),
        ("cat/sub/b.jpg", "cat"),
        ("dog/c.jpg", "dog"),
    ]
    .iter()
    .map(|(p, v)| (p.as_bytes().to_vec(), "class".to_string(), v.to_string()))
    .collect();
    assert_eq!(label_rows(&repo), want);
    let pattern: Option<String> = db(&repo)
        .query_row("SELECT label_pattern FROM snapshot", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pattern.as_deref(), Some("{class}/**"));
}

#[test]
fn labelled_ingest_moves_repo_to_v3() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    ingest_with(&repo, &src, Some("{class}/**"));
    let cfg = Config::load(&repo.root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 3);
    assert_eq!(user_version(&repo), 3);
}

#[test]
fn unlabelled_ingest_stays_v2() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    ingest_with(&repo, &src, None);
    let cfg = Config::load(&repo.root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 2);
    assert_eq!(user_version(&repo), 2);
}

#[test]
fn non_utf8_class_is_reported_not_labelled() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    // Some filesystems (APFS) refuse non-UTF-8 names; the catalog-level
    // test below covers the behaviour there.
    if std::fs::create_dir(src.join(std::ffi::OsStr::from_bytes(b"\xff"))).is_err() {
        eprintln!("filesystem rejects non-UTF-8 names; skipping");
        return;
    }
    let mut t = TreeBuilder::new(&src);
    t.file(b"\xff/x.jpg", b"xxx");
    let report = ingest_with(&repo, &src, Some("{class}/**"));
    assert_eq!(report.label_not_utf8, vec![b"\xff/x.jpg".to_vec()]);
    assert_eq!(report.labelled_files, 3);
    let rows = label_rows(&repo);
    assert!(rows.iter().all(|(p, _, _)| p != b"\xff/x.jpg"));
    assert!(rows.iter().any(|(p, _, _)| p == b"cat/a.jpg"));
}

#[test]
fn labels_are_not_in_manifest() {
    let (_tmp, repo_a, src) = setup();
    tree(&src);
    let a = ingest_with(&repo_a, &src, None);
    let repo_b = Repo::init(&_tmp.path().join("r2")).unwrap();
    let b = ingest_with(&repo_b, &src, Some("{class}/**"));
    assert_eq!(a.manifest_hash, b.manifest_hash);
}

#[test]
fn replace_labels_reports_non_utf8_paths_and_replaces_rows() {
    use drmanhattan_core::catalog::Catalog;
    use drmanhattan_core::ids::Id;
    use drmanhattan_core::labels::replace_labels;
    let (_tmp, repo, src) = setup();
    tree(&src);
    let report = ingest_with(&repo, &src, None);
    let conn = db(&repo);
    // A file under a directory whose name is not UTF-8, added by hand.
    let (parent, mode): (Vec<u8>, i64) = conn
        .query_row(
            "SELECT id, mode FROM entry WHERE path = x'636174'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let bad_dir = Id::new_v7();
    let bad_file = Id::new_v7();
    for (id, par, name, path, kind) in [
        (bad_dir, parent.clone(), &b"\xff"[..], &b"\xff"[..], "dir"),
        (
            bad_file,
            bad_dir.as_bytes().to_vec(),
            &b"x.jpg"[..],
            &b"\xff/x.jpg"[..],
            "file",
        ),
    ] {
        conn.execute(
            "INSERT INTO entry(id, snapshot_id, parent_id, name, path, kind, mode, mtime_ns, status) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 'ok')",
            rusqlite::params![id.as_bytes().to_vec(), report.snapshot.as_bytes().to_vec(), par, name, path, kind, mode],
        )
        .unwrap();
    }
    drop(conn);
    let cat = Catalog::open(&repo.catalog_path()).unwrap();
    let p = LabelPattern::parse("{class}/**").unwrap();
    let stats = replace_labels(&cat, report.snapshot, Some(&p)).unwrap();
    assert_eq!(stats.labelled_files, 3);
    assert_eq!(stats.not_utf8, vec![b"\xff/x.jpg".to_vec()]);
    // Running again replaces rather than duplicates; None clears.
    assert_eq!(
        replace_labels(&cat, report.snapshot, Some(&p)).unwrap(),
        stats
    );
    assert_eq!(label_rows(&repo).len(), 3);
    replace_labels(&cat, report.snapshot, None).unwrap();
    assert!(label_rows(&repo).is_empty());
}
