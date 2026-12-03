use drmanhattan_core::catalog::writer::{spawn_catalog_writer, CatalogOp, CatalogStats};
use drmanhattan_core::catalog::Catalog;
use drmanhattan_core::compress::Compression;
use drmanhattan_core::error::Error;
use drmanhattan_core::ids::{Hash32, Id};
use drmanhattan_core::model::{
    ContentRow, EntryKind, EntryRow, EntryStatus, PackRow, SnapshotRow, SnapshotStatus, UnitRow,
};
use drmanhattan_core::pack::UnitKind;
use drmanhattan_core::sniff::{Format, ProfileKind};
use std::sync::mpsc::channel;

fn snap(id: Id, status: SnapshotStatus, started_at: i64) -> SnapshotRow {
    SnapshotRow {
        id,
        status,
        source_root: b"/src".to_vec(),
        host: "h".into(),
        tool_version: "0".into(),
        started_at,
        completed_at: None,
        note: None,
        manifest_hash: None,
        ext_manifest_hash: None,
        source_manifest_hash: None,
        record_unit: None,
        entry_count: None,
        file_bytes: None,
        screened_out: 0,
        label_pattern: None,
    }
}

fn entry(snapshot: Id, parent: Option<Id>, name: &[u8], path: &[u8]) -> EntryRow {
    EntryRow {
        id: Id::new_v7(),
        snapshot_id: snapshot,
        parent_id: parent,
        name: name.to_vec(),
        path: path.to_vec(),
        kind: EntryKind::File,
        mode: 0o644,
        mtime_ns: -5,
        size: Some(0),
        content_hash: None,
        link_target: None,
        hardlink_group: None,
        status: EntryStatus::Ok,
    }
}

fn unit(h: Hash32, pack: Id, off: i64) -> UnitRow {
    UnitRow {
        hash: h,
        kind: UnitKind::RawChunk,
        raw_size: 10,
        stored_size: 8,
        compression: Compression::Zstd,
        pack_id: pack,
        pack_offset: off,
    }
}

fn setup() -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("catalog.sqlite");
    Catalog::open(&path).unwrap();
    (tmp, path)
}

/// True when another connection cannot take the write lock right now.
fn writer_holds_lock(path: &std::path::Path) -> bool {
    let c = rusqlite::Connection::open(path).unwrap();
    c.busy_timeout(std::time::Duration::ZERO).unwrap();
    match c.execute_batch("BEGIN IMMEDIATE") {
        Ok(()) => {
            c.execute_batch("ROLLBACK").unwrap();
            false
        }
        Err(rusqlite::Error::SqliteFailure(e, _))
            if e.code == rusqlite::ErrorCode::DatabaseBusy =>
        {
            true
        }
        Err(e) => panic!("unexpected error: {e}"),
    }
}

fn wait_until(mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !cond() {
        assert!(
            std::time::Instant::now() < deadline,
            "condition not reached within 5s"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn enum_strings_round_trip() {
    for c in [Compression::None, Compression::Zstd] {
        assert_eq!(Compression::parse(c.as_str()), Some(c));
    }
    for k in [
        UnitKind::RawChunk,
        UnitKind::SnapshotRecord,
        UnitKind::PurgeRecord,
    ] {
        assert_eq!(UnitKind::parse(k.as_str()), Some(k));
    }
    for p in [ProfileKind::Text, ProfileKind::Binary] {
        assert_eq!(ProfileKind::parse(p.as_str()), Some(p));
    }
    for (k, n) in [
        (EntryKind::Dir, 0),
        (EntryKind::File, 1),
        (EntryKind::Symlink, 2),
    ] {
        assert_eq!(EntryKind::parse(k.as_str()), Some(k));
        assert_eq!(k.as_u8(), n);
    }
    for s in [
        EntryStatus::Ok,
        EntryStatus::Unstable,
        EntryStatus::ScreenedOut,
        EntryStatus::ScreenError,
        EntryStatus::Purged,
    ] {
        assert_eq!(EntryStatus::parse(s.as_str()), Some(s));
    }
    for s in [
        SnapshotStatus::InProgress,
        SnapshotStatus::Complete,
        SnapshotStatus::Failed,
        SnapshotStatus::Damaged,
    ] {
        assert_eq!(SnapshotStatus::parse(s.as_str()), Some(s));
    }
    assert_eq!(Compression::parse("lz4"), None);
    assert_eq!(UnitKind::parse(""), None);
    assert_eq!(ProfileKind::parse("Text"), None);
}

#[test]
fn open_readonly_missing_path_errors_without_creating() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("nope.sqlite");
    assert!(Catalog::open_readonly(&path).is_err());
    assert!(!path.exists());
}

#[test]
fn open_rejects_unversioned_db_with_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("c.sqlite");
    {
        let c = rusqlite::Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE stray(x)").unwrap();
    }
    assert!(matches!(Catalog::open(&path), Err(Error::Corrupt(_))));
}

#[test]
fn resolve_snapshot_rejects_bad_input() {
    let (_t, path) = setup();
    let cat = Catalog::open_readonly(&path).unwrap();
    assert!(matches!(
        cat.resolve_snapshot("zzzzzzzz"),
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        cat.resolve_snapshot(&"a".repeat(33)),
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        cat.resolve_snapshot("latest"),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn schema_has_all_tables() {
    let (_t, path) = setup();
    let conn = rusqlite::Connection::open(&path).unwrap();
    let mut names: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    names.sort();
    let mut want = vec![
        "snapshot",
        "entry",
        "content",
        "content_unit",
        "unit",
        "pack",
        "xattr",
        "media",
        "label",
        "provenance",
        "screen_hit",
        "purge_log",
    ];
    want.sort();
    assert_eq!(names, want);
    let v: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, 2);
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
}

#[test]
fn blob_order_is_bytewise() {
    let (_t, path) = setup();
    let sid = Id::new_v7();
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(snap(
        sid,
        SnapshotStatus::InProgress,
        1,
    )))
    .unwrap();
    for n in [&b"a-c"[..], b"a", b"\xff", b"B"] {
        tx.send(CatalogOp::InsertEntry(entry(sid, None, n, n)))
            .unwrap();
    }
    drop(tx);
    let stats = h.join().unwrap().unwrap();
    assert_eq!(stats, CatalogStats { ops: 5, commits: 1 });
    let cat = Catalog::open_readonly(&path).unwrap();
    let names: Vec<Vec<u8>> = cat
        .children(sid, None)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(
        names,
        vec![
            b"B".to_vec(),
            b"a".to_vec(),
            b"a-c".to_vec(),
            b"\xff".to_vec()
        ]
    );
}

#[test]
fn writer_commits_only_on_commit() {
    let (_t, path) = setup();
    let sid = Id::new_v7();
    let count = |p: &std::path::Path| -> i64 {
        let c = rusqlite::Connection::open(p).unwrap();
        c.query_row("SELECT count(*) FROM entry", [], |r| r.get(0))
            .unwrap()
    };
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(snap(
        sid,
        SnapshotStatus::InProgress,
        1,
    )))
    .unwrap();
    tx.send(CatalogOp::Commit).unwrap();
    tx.send(CatalogOp::InsertEntry(entry(sid, None, b"", b"")))
        .unwrap();
    // The writer holds SQLite's write lock exactly while a transaction is
    // open. The snapshot row being visible proves the first transaction
    // committed, so a held lock after that can only be the second transaction,
    // which has applied the entry op without committing it.
    let snapshots = |p: &std::path::Path| -> i64 {
        let c = rusqlite::Connection::open(p).unwrap();
        c.query_row("SELECT count(*) FROM snapshot", [], |r| r.get(0))
            .unwrap()
    };
    wait_until(|| snapshots(&path) == 1 && writer_holds_lock(&path));
    assert_eq!(count(&path), 0);
    tx.send(CatalogOp::Commit).unwrap();
    // Wait for the entry itself to become visible rather than for the lock to
    // be free, which is also true in the gap between the two transactions.
    wait_until(|| count(&path) == 1);
    drop(tx);
    assert_eq!(h.join().unwrap().unwrap().commits, 2);
}

#[test]
fn writer_error_rolls_back_and_returns() {
    let (_t, path) = setup();
    let sid = Id::new_v7();
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(snap(
        sid,
        SnapshotStatus::InProgress,
        1,
    )))
    .unwrap();
    let e = entry(sid, None, b"x", b"x");
    tx.send(CatalogOp::InsertEntry(e.clone())).unwrap();
    tx.send(CatalogOp::InsertEntry(e)).unwrap();
    let r = h.join().unwrap();
    assert!(matches!(r, Err(Error::Sqlite(_))));
    let cat = Catalog::open_readonly(&path).unwrap();
    assert!(cat.snapshots().unwrap().is_empty());
}

#[test]
fn resolve_snapshot_forms() {
    let (_t, path) = setup();
    let mk = |first: [u8; 4], tail: u8| {
        let mut b = [0u8; 16];
        b[..4].copy_from_slice(&first);
        b[15] = tail;
        Id(b)
    };
    let a = mk([0xAB, 0xCD, 0xEF, 0x01], 1);
    let b = mk([0xAB, 0xCD, 0xEF, 0x01], 2);
    let c = mk([0x11, 0x22, 0x33, 0x44], 3);
    let d = mk([0x55, 0x66, 0x77, 0x88], 4);
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(snap(
        a,
        SnapshotStatus::Complete,
        10,
    )))
    .unwrap();
    tx.send(CatalogOp::UpsertSnapshot(snap(
        b,
        SnapshotStatus::Complete,
        20,
    )))
    .unwrap();
    tx.send(CatalogOp::UpsertSnapshot(snap(
        c,
        SnapshotStatus::Complete,
        30,
    )))
    .unwrap();
    // Newer but not complete: must not be "latest".
    tx.send(CatalogOp::UpsertSnapshot(snap(
        d,
        SnapshotStatus::InProgress,
        40,
    )))
    .unwrap();
    drop(tx);
    h.join().unwrap().unwrap();
    let cat = Catalog::open_readonly(&path).unwrap();
    assert_eq!(cat.resolve_snapshot("latest").unwrap(), c);
    assert_eq!(cat.resolve_snapshot(&c.to_string()).unwrap(), c);
    assert_eq!(cat.resolve_snapshot("11223344").unwrap(), c);
    assert_eq!(cat.resolve_snapshot("1122-3344").unwrap(), c);
    assert_eq!(cat.resolve_snapshot("55667788").unwrap(), d);
    assert!(matches!(
        cat.resolve_snapshot("abcdef01"),
        Err(Error::Ambiguous(_))
    ));
    assert!(matches!(
        cat.resolve_snapshot("ABCDEF01"),
        Err(Error::Ambiguous(_))
    ));
    // A longer prefix disambiguates.
    assert_eq!(cat.resolve_snapshot(&b.to_string()).unwrap(), b);
    assert!(matches!(
        cat.resolve_snapshot("deadbeef"),
        Err(Error::NotFound(_))
    ));
    match cat.resolve_snapshot("abc") {
        Err(Error::NotFound(m)) => assert!(m.contains("too short")),
        other => panic!("{other:?}"),
    }
    assert_eq!(cat.snapshot(a).unwrap().status, SnapshotStatus::Complete);
    assert!(matches!(
        cat.snapshot(Id::new_v7()),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn content_units_in_seq_order() {
    let (_t, path) = setup();
    let pack = Id::new_v7();
    let ch = Hash32::of(b"whole");
    // Unit hashes deliberately not in hash order relative to seq.
    let u: Vec<Hash32> = [b"z", b"a", b"m"].iter().map(|b| Hash32::of(*b)).collect();
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertPack(PackRow {
        id: pack,
        size: 1,
        sealed: false,
        blake3: None,
    }))
    .unwrap();
    for (i, x) in u.iter().enumerate() {
        tx.send(CatalogOp::InsertUnit(unit(*x, pack, i as i64 * 100)))
            .unwrap();
    }
    let crow = ContentRow {
        hash: ch,
        size: 30,
        format: Some(Format::Png),
        profile: ProfileKind::Binary,
        unit_count: 3,
    };
    tx.send(CatalogOp::InsertContent(crow.clone(), u.clone()))
        .unwrap();
    // Re-sending is a no-op.
    tx.send(CatalogOp::InsertContent(crow.clone(), u.clone()))
        .unwrap();
    tx.send(CatalogOp::InsertMedia {
        content: ch,
        width: 3,
        height: 4,
    })
    .unwrap();
    drop(tx);
    h.join().unwrap().unwrap();
    let cat = Catalog::open_readonly(&path).unwrap();
    let got: Vec<Hash32> = cat
        .content_units(&ch)
        .unwrap()
        .into_iter()
        .map(|r| r.hash)
        .collect();
    assert_eq!(got, u);
    let p = cat.pack(pack).unwrap();
    assert_eq!((p.size, p.sealed, p.blake3), (1, false, None));
    assert!(matches!(cat.pack(Id::new_v7()), Err(Error::NotFound(_))));
    assert_eq!(cat.content(&ch).unwrap(), crow);
    assert!(cat.has_content(&ch).unwrap());
    assert!(!cat.has_content(&Hash32::of(b"nope")).unwrap());
    assert!(cat.has_unit(&u[0]).unwrap());
    assert_eq!(cat.unit(&u[1]).unwrap(), unit(u[1], pack, 100));
    assert!(matches!(
        cat.unit(&Hash32::of(b"nope")),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn entry_queries_and_xattrs() {
    let (_t, path) = setup();
    let sid = Id::new_v7();
    let ch = Hash32::of(b"c");
    let root = entry(sid, None, b"", b"");
    let mut f = entry(sid, Some(root.id), b"f", b"f");
    f.content_hash = Some(ch);
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(snap(
        sid,
        SnapshotStatus::InProgress,
        1,
    )))
    .unwrap();
    tx.send(CatalogOp::InsertContent(
        ContentRow {
            hash: ch,
            size: 0,
            format: None,
            profile: ProfileKind::Text,
            unit_count: 0,
        },
        vec![],
    ))
    .unwrap();
    tx.send(CatalogOp::InsertEntry(root.clone())).unwrap();
    tx.send(CatalogOp::InsertEntry(f.clone())).unwrap();
    tx.send(CatalogOp::InsertXattr(
        f.id,
        b"user.b".to_vec(),
        b"2".to_vec(),
    ))
    .unwrap();
    tx.send(CatalogOp::InsertXattr(
        f.id,
        b"user.a".to_vec(),
        b"1".to_vec(),
    ))
    .unwrap();
    drop(tx);
    h.join().unwrap().unwrap();
    let cat = Catalog::open_readonly(&path).unwrap();
    assert_eq!(cat.entry(f.id).unwrap(), f);
    assert_eq!(cat.entry_by_path(sid, b"f").unwrap(), f);
    assert_eq!(cat.children(sid, Some(root.id)).unwrap(), vec![f.clone()]);
    assert_eq!(cat.children(sid, None).unwrap(), vec![root]);
    assert_eq!(cat.entries_with_content(&ch).unwrap(), vec![f.clone()]);
    assert_eq!(
        cat.xattrs(f.id).unwrap(),
        vec![
            (b"user.a".to_vec(), b"1".to_vec()),
            (b"user.b".to_vec(), b"2".to_vec())
        ]
    );
    assert!(matches!(
        cat.entry_by_path(sid, b"missing"),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn snapshot_upsert_updates_all_columns() {
    let (_t, path) = setup();
    let sid = Id::new_v7();
    let mut s = snap(sid, SnapshotStatus::InProgress, 1);
    let (tx, rx) = channel();
    let h = spawn_catalog_writer(path.clone(), rx);
    tx.send(CatalogOp::UpsertSnapshot(s.clone())).unwrap();
    s.status = SnapshotStatus::Complete;
    s.completed_at = Some(9);
    s.manifest_hash = Some(Hash32::of(b"m"));
    s.entry_count = Some(3);
    s.note = Some("n".into());
    tx.send(CatalogOp::UpsertSnapshot(s.clone())).unwrap();
    drop(tx);
    h.join().unwrap().unwrap();
    let cat = Catalog::open_readonly(&path).unwrap();
    assert_eq!(cat.snapshot(sid).unwrap(), s);
    assert_eq!(cat.snapshots().unwrap().len(), 1);
}

#[test]
fn future_user_version_rejected() {
    let (_t, path) = setup();
    {
        let c = rusqlite::Connection::open(&path).unwrap();
        c.pragma_update(None, "user_version", 4).unwrap();
    }
    assert!(matches!(Catalog::open(&path), Err(Error::Corrupt(_))));
    assert!(matches!(
        Catalog::open_readonly(&path),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn readonly_connection_cannot_write() {
    let (_t, path) = setup();
    let cat = Catalog::open_readonly(&path).unwrap();
    assert!(cat.snapshots().unwrap().is_empty());
    let c =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    assert!(c.execute("DELETE FROM snapshot", []).is_err());
}

fn set_user_version(path: &std::path::Path, v: i64) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.pragma_update(None, "user_version", v).unwrap();
}

fn user_version(path: &std::path::Path) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn new_catalog_is_version_2() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("r");
    let repo = drmanhattan_core::repo::Repo::init(&root).unwrap();
    assert_eq!(user_version(&repo.catalog_path()), 2);
    let cfg = drmanhattan_core::config::Config::load(&root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 2);
}

#[test]
fn version_1_repository_opens_and_stays_1() {
    use drmanhattan_core::ingest::{self, IngestOptions};
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("r");
    let repo = drmanhattan_core::repo::Repo::init(&root).unwrap();
    set_user_version(&repo.catalog_path(), 1);
    let cfg = drmanhattan_core::config::Config {
        format_version: 1,
        ..Default::default()
    };
    cfg.save(&root.join("wmk.toml")).unwrap();
    let repo = drmanhattan_core::repo::Repo::open(&root).unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("a"), b"hello").unwrap();
    ingest::run(&repo, &src, &IngestOptions::default()).unwrap();
    assert_eq!(user_version(&repo.catalog_path()), 1);
    let cfg = drmanhattan_core::config::Config::load(&root.join("wmk.toml")).unwrap();
    assert_eq!(cfg.format_version, 1);
}

#[test]
fn version_4_is_refused() {
    let (_tmp, path) = setup();
    set_user_version(&path, 4);
    assert!(Catalog::open(&path).is_err());
    assert!(Catalog::open_readonly(&path).is_err());
}

#[test]
fn damaged_status_round_trips() {
    let (_tmp, path) = setup();
    let cat = Catalog::open(&path).unwrap();
    let s = snap(Id::new_v7(), SnapshotStatus::Damaged, 5);
    cat.upsert_snapshot(&s).unwrap();
    assert_eq!(cat.snapshot(s.id).unwrap(), s);
}

#[test]
fn upgrade_to_v3_is_idempotent_and_adds_label_record() {
    let (_tmp, path) = setup();
    let cat = Catalog::open(&path).unwrap();
    cat.upgrade_to_v3().unwrap();
    cat.upgrade_to_v3().unwrap();
    drop(cat);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let v: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, 3);
    // (name, notnull, pk) for each column, in order.
    let cols: Vec<(String, bool, bool)> = conn
        .prepare("PRAGMA table_info(label_record)")
        .unwrap()
        .query_map([], |r| Ok((r.get(1)?, r.get(3)?, r.get::<_, i64>(5)? > 0)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let want: Vec<(String, bool, bool)> = [
        ("snapshot_id", false, true),
        ("seq", true, false),
        ("unit_hash", true, false),
    ]
    .iter()
    .map(|(n, nn, pk)| (n.to_string(), *nn, *pk))
    .collect();
    assert_eq!(cols, want);
    assert!(Catalog::open(&path).is_ok());
    assert!(Catalog::open_readonly(&path).is_ok());
}
