//! Replace a snapshot's labels after ingest, durably: the replacement is a
//! `label_record` unit in a pack of its own, and the catalog rows follow in
//! one transaction.

use super::{replace_labels_in, LabelPattern, LabelRecord};
use crate::catalog::writer::{apply, CatalogOp};
use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::ids::{Hash32, Id};
use crate::ingest::now_ns;
use crate::ingest::record::unit;
use crate::model::{PackRow, UnitRow};
use crate::pack::{PackWriter, RecordHeader, SealedPack, UnitKind};
use crate::repo::Repo;

/// What a relabel did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelabelReport {
    pub seq: i64,
    /// Hash of the `label_record` unit.
    pub unit: Hash32,
    pub labelled_files: u64,
    pub not_utf8: Vec<Vec<u8>>,
}

/// Replace `snapshot`'s labels with those of `pattern` (`None` clears them).
pub fn relabel(repo: &Repo, snapshot: Id, pattern: Option<&LabelPattern>) -> Result<RelabelReport> {
    let _lock = repo.lock_writer()?;
    let cat = Catalog::open(&repo.catalog_path())?;
    relabel_in(repo, &cat, snapshot, pattern)
}

/// [`relabel`] on `cat`, with the writer lock already held.
fn relabel_in(
    repo: &Repo,
    cat: &Catalog,
    snapshot: Id,
    pattern: Option<&LabelPattern>,
) -> Result<RelabelReport> {
    let conn = &cat.conn;
    // Before the upgrade: an unknown snapshot leaves the repository's
    // format version as it was.
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM snapshot WHERE id = ?1)",
        [&snapshot],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(Error::NotFound(format!("snapshot {snapshot}")));
    }
    repo.ensure_format_v3(cat)?;
    let previous: Option<i64> = conn
        .query_row(
            "SELECT seq FROM label_record WHERE snapshot_id = ?1",
            [&snapshot],
            |r| r.get(0),
        )
        .map(Some)
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(None),
            e => Err(e),
        })?;
    let seq = previous.unwrap_or(0) + 1;

    let record = LabelRecord {
        snapshot_id: snapshot,
        seq,
        label_pattern: pattern.map(|p| p.to_string()),
        written_at: now_ns()?,
    };
    let Written {
        header,
        offset,
        sealed,
    } = write_record(repo, &record)?;
    let pack_id = sealed.id;

    // A relabel that returns must survive a power cut: under the catalog's
    // `synchronous=NORMAL` the last commits may roll back, so this one
    // fsyncs the WAL (as `Catalog::upsert_snapshot_durable` does).
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let outcome = (|| -> Result<_> {
        apply(
            conn,
            CatalogOp::UpsertPack(PackRow {
                id: pack_id,
                size: i64::try_from(sealed.size)
                    .map_err(|_| Error::Corrupt("pack size exceeds i64".into()))?,
                sealed: true,
                blake3: Some(sealed.blake3),
            }),
        )?;
        apply(
            conn,
            CatalogOp::InsertUnit(UnitRow {
                hash: header.unit_hash,
                kind: UnitKind::LabelRecord,
                raw_size: header.raw_len as i64,
                stored_size: header.stored_len as i64,
                compression: header.compression,
                pack_id,
                pack_offset: offset as i64,
            }),
        )?;
        conn.execute(
            "INSERT INTO label_record(snapshot_id, seq, unit_hash) VALUES (?1, ?2, ?3) \
             ON CONFLICT(snapshot_id) DO UPDATE SET seq = excluded.seq, \
             unit_hash = excluded.unit_hash",
            rusqlite::params![&snapshot, seq, &header.unit_hash],
        )?;
        replace_labels_in(conn, snapshot, pattern)
    })();
    match outcome {
        Ok(stats) => {
            conn.execute_batch("COMMIT")?;
            Ok(RelabelReport {
                seq,
                unit: header.unit_hash,
                labelled_files: stats.labelled_files,
                not_utf8: stats.not_utf8,
            })
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// A label record written to a pack of its own.
struct Written {
    header: RecordHeader,
    offset: u64,
    sealed: SealedPack,
}

/// Write `record` as the only unit of a new pack and seal it (fsyncing the
/// pack and its directory). Touches no catalog.
fn write_record(repo: &Repo, record: &LabelRecord) -> Result<Written> {
    let (header, payload) = unit(
        UnitKind::LabelRecord,
        record.encode()?,
        repo.config.compression.level,
    )?;
    let mut writer = PackWriter::create(&repo.packs_dir(), Id::new_v7())?;
    let offset = writer.append(&header, &payload)?;
    let sealed = writer.seal()?;
    Ok(Written {
        header,
        offset,
        sealed,
    })
}

/// Test seam: write `record` to a pack exactly as [`relabel`] does, without
/// the lock or any catalog change (a record the catalog never counted, as a
/// crash before the commit leaves). Returns the unit's hash.
#[cfg(feature = "test-seams")]
#[doc(hidden)]
pub fn __write_record_for_test(repo: &Repo, record: LabelRecord) -> Result<Hash32> {
    Ok(write_record(repo, &record)?.header.unit_hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::{self, IngestOptions};

    /// The catalog runs `synchronous=NORMAL`, under which a power cut can
    /// roll back the last commits. A relabel that returned must survive one,
    /// so its commit runs under `synchronous=FULL`, as ingest's final
    /// `upsert_snapshot_durable` does.
    #[test]
    fn relabel_commits_with_synchronous_full() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = Repo::init(&tmp.path().join("r")).unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir_all(src.join("cat")).unwrap();
        std::fs::write(src.join("cat/a.jpg"), b"aaa").unwrap();
        let snap = ingest::run(&repo, &src, &IngestOptions::default())
            .unwrap()
            .snapshot;
        let cat = Catalog::open(&repo.catalog_path()).unwrap();
        let sync = |c: &Catalog| -> i64 {
            c.conn
                .query_row("PRAGMA synchronous", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(sync(&cat), 1, "NORMAL by default");
        let p = LabelPattern::parse("{class}/**").unwrap();
        let report = relabel_in(&repo, &cat, snap, Some(&p)).unwrap();
        assert_eq!(report.labelled_files, 1);
        assert_eq!(sync(&cat), 2, "FULL");
    }
}
