mod common;

use common::TreeBuilder;
use drmanhattan_core::config::Config;
use drmanhattan_core::ingest::{self, IngestOptions, IngestReport};
use drmanhattan_core::labels::{self, LabelPattern};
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
    if std::fs::create_dir(src.join(std::ffi::OsStr::from_bytes(b"\x80"))).is_err() {
        eprintln!("filesystem rejects non-UTF-8 names; skipping");
        return;
    }
    // Files are labelled in bytewise path order: `\x80/` comes after
    // `cat/` and `dog/`, and `é/` (0xc3 0xa9) after it, so a file is
    // labelled after the one that is not.
    let mut t = TreeBuilder::new(&src);
    t.file(b"\x80/x.jpg", b"xxx");
    t.file("é/y.jpg".as_bytes(), b"yyy");
    let report = ingest_with(&repo, &src, Some("{class}/**"));
    assert_eq!(report.label_not_utf8, vec![b"\x80/x.jpg".to_vec()]);
    assert_eq!(report.labelled_files, 4);
    let rows = label_rows(&repo);
    assert!(rows.iter().all(|(p, _, _)| p != b"\x80/x.jpg"));
    assert!(rows.iter().any(|(p, _, _)| p == b"cat/a.jpg"));
    assert!(rows
        .iter()
        .any(|(p, _, v)| p == "é/y.jpg".as_bytes() && v == "é"));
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
    // Labelled after `\x80/x.jpg` in bytewise path order (0xc3 > 0x80).
    TreeBuilder::new(&src).file("é/y.jpg".as_bytes(), b"yyy");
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
        (bad_dir, parent.clone(), &b"\x80"[..], &b"\x80"[..], "dir"),
        (
            bad_file,
            bad_dir.as_bytes().to_vec(),
            &b"x.jpg"[..],
            &b"\x80/x.jpg"[..],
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
    assert_eq!(stats.labelled_files, 4);
    assert_eq!(stats.not_utf8, vec![b"\x80/x.jpg".to_vec()]);
    // Running again replaces rather than duplicates; None clears.
    assert_eq!(
        replace_labels(&cat, report.snapshot, Some(&p)).unwrap(),
        stats
    );
    assert_eq!(label_rows(&repo).len(), 4);
    replace_labels(&cat, report.snapshot, None).unwrap();
    assert!(label_rows(&repo).is_empty());
}

// ---- relabel ----

#[test]
fn label_record_roundtrip() {
    use drmanhattan_core::ids::Id;
    use drmanhattan_core::labels::LabelRecord;
    for pattern in [Some("{class}/**".to_string()), None] {
        let r = LabelRecord {
            snapshot_id: Id::new_v7(),
            seq: 7,
            label_pattern: pattern,
            written_at: 1_700_000_000_000_000_000,
        };
        assert_eq!(LabelRecord::decode(&r.encode().unwrap()).unwrap(), r);
    }
    // An extra field is corruption, and so is a missing one.
    let id = Id::new_v7();
    let mk = |extra: bool, with_seq: bool| {
        use ciborium::Value;
        let mut m = vec![(
            Value::Text("snapshot_id".into()),
            Value::Bytes(id.as_bytes().to_vec()),
        )];
        if with_seq {
            m.push((Value::Text("seq".into()), Value::Integer(1.into())));
        }
        m.push((Value::Text("label_pattern".into()), Value::Null));
        m.push((Value::Text("written_at".into()), Value::Integer(5.into())));
        if extra {
            m.push((Value::Text("bogus".into()), Value::Integer(1.into())));
        }
        let mut out = Vec::new();
        ciborium::into_writer(&Value::Map(m), &mut out).unwrap();
        out
    };
    assert!(LabelRecord::decode(&mk(false, true)).is_ok());
    assert!(LabelRecord::decode(&mk(true, true)).is_err());
    assert!(LabelRecord::decode(&mk(false, false)).is_err());
}

fn relabel_to(
    repo: &Repo,
    snap: drmanhattan_core::ids::Id,
    p: Option<&str>,
) -> labels::RelabelReport {
    let p = p.map(|s| LabelPattern::parse(s).unwrap());
    labels::relabel(repo, snap, p.as_ref()).unwrap()
}

fn stored_pattern(repo: &Repo) -> Option<String> {
    db(repo)
        .query_row("SELECT label_pattern FROM snapshot", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn relabel_replaces_rows() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, Some("{class}/**"));
    let a = relabel_to(&repo, r.snapshot, Some("{a}/**"));
    assert_eq!(a.seq, 1);
    assert_eq!(a.labelled_files, 3);
    let rows = label_rows(&repo);
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|(_, s, _)| s == "a"));
    assert_eq!(stored_pattern(&repo).as_deref(), Some("{a}/**"));
    let b = relabel_to(&repo, r.snapshot, Some("{a}/**"));
    assert_eq!(b.seq, 2);
    let (seq, unit): (i64, Vec<u8>) = db(&repo)
        .query_row("SELECT seq, unit_hash FROM label_record", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!((seq, unit), (2, b.unit.0.to_vec()));
}

#[test]
fn relabel_clear() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, Some("{class}/**"));
    let rep = relabel_to(&repo, r.snapshot, None);
    assert_eq!(rep.labelled_files, 0);
    assert!(label_rows(&repo).is_empty());
    assert_eq!(stored_pattern(&repo), None);
}

#[test]
fn relabel_writes_a_label_record_unit() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, None);
    let rep = relabel_to(&repo, r.snapshot, Some("{class}/**"));
    let kind: String = db(&repo)
        .query_row(
            "SELECT kind FROM unit WHERE hash = ?1",
            [rep.unit.0.to_vec()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kind, "label_record");
    let v = drmanhattan_core::verify::run(&repo, None, false).unwrap();
    assert!(v.problems.is_empty(), "{:?}", v.problems);
}

/// An unknown snapshot is refused before the upgrade: the repository keeps
/// format version 2.
#[test]
fn relabel_unknown_snapshot_leaves_v2_repo_at_v2() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    ingest_with(&repo, &src, None);
    let p = LabelPattern::parse("{class}/**").unwrap();
    let unknown = drmanhattan_core::ids::Id::new_v7();
    let err = labels::relabel(&repo, unknown, Some(&p)).unwrap_err();
    assert!(
        matches!(err, drmanhattan_core::error::Error::NotFound(_)),
        "{err:?}"
    );
    assert_eq!(user_version(&repo), 2);
    let cfg = Config::load(&repo.root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 2);
}

#[test]
fn relabel_upgrades_v2_repo() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, None);
    assert_eq!(user_version(&repo), 2);
    relabel_to(&repo, r.snapshot, Some("{class}/**"));
    assert_eq!(user_version(&repo), 3);
    let cfg = Config::load(&repo.root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 3);
}

// ---- verify ----

fn verify(repo: &Repo, quick: bool) -> drmanhattan_core::verify::VerifyReport {
    drmanhattan_core::verify::run(repo, None, quick).unwrap()
}

/// Verify checks a relabelled snapshot's label record and its pack.
#[test]
fn relabelled_repo_verifies_clean() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, Some("{class}/**"));
    let (quick, full) = (verify(&repo, true), verify(&repo, false));
    relabel_to(&repo, r.snapshot, Some("{a}/**"));
    for (before, quick) in [(quick, true), (full, false)] {
        let after = verify(&repo, quick);
        assert!(after.problems.is_empty(), "{:?}", after.problems);
        assert_eq!(
            after.units_checked,
            before.units_checked + 1,
            "quick {quick}"
        );
        assert_eq!(
            after.packs_checked,
            before.packs_checked + 1,
            "quick {quick}"
        );
    }
}

/// A damaged label record is a problem naming its unit for full verify;
/// quick reads no payloads. The pack holding it fails its BLAKE3 too.
#[test]
fn damaged_label_record_fails_full_verify() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, None);
    let rep = relabel_to(&repo, r.snapshot, Some("{class}/**"));
    common::flip_unit(&repo, &rep.unit);
    assert!(verify(&repo, true).problems.is_empty());
    let problems = verify(&repo, false).problems;
    let unit = rep.unit.to_string();
    assert!(
        problems
            .iter()
            .any(|p| p.contains(&format!("label record unit {unit}"))),
        "{problems:?}"
    );
    assert!(
        problems.iter().any(|p| p.contains("BLAKE3 mismatch")),
        "{problems:?}"
    );
}

/// Full verify decodes the record and requires it to match its row.
#[test]
fn label_record_disagreeing_with_its_row_fails_full_verify() {
    let (_tmp, repo, src) = setup();
    tree(&src);
    let r = ingest_with(&repo, &src, None);
    let rep = relabel_to(&repo, r.snapshot, Some("{class}/**"));
    db(&repo)
        .execute("UPDATE label_record SET seq = 7", [])
        .unwrap();
    assert!(verify(&repo, true).problems.is_empty());
    let problems = verify(&repo, false).problems;
    assert_eq!(
        problems,
        vec![format!(
            "snapshot {}: label record unit {}: seq 1 disagrees with catalog seq 7",
            r.snapshot, rep.unit
        )]
    );
}
