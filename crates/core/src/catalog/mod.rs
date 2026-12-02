//! SQLite catalog: connection setup, schema bootstrap and read queries.

pub mod schema;
pub mod writer;

use crate::compress::Compression;
use crate::display::display_bytes;
use crate::error::{Error, Result};
use crate::ids::{Hash32, Id};
use crate::model::{
    ContentRow, EntryKind, EntryRow, EntryStatus, PackRow, SnapshotRow, SnapshotStatus, UnitRow,
};
use crate::pack::UnitKind;
use crate::sniff::{Format, ProfileKind};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row};
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

const BUSY_TIMEOUT: Duration = Duration::from_millis(5000);

impl ToSql for Hash32 {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(ValueRef::Blob(&self.0)))
    }
}

impl FromSql for Hash32 {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let b = value.as_blob()?;
        let arr: [u8; 32] = b.try_into().map_err(|_| FromSqlError::InvalidBlobSize {
            expected_size: 32,
            blob_size: b.len(),
        })?;
        Ok(Hash32(arr))
    }
}

impl ToSql for Id {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(ValueRef::Blob(&self.0)))
    }
}

impl FromSql for Id {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let b = value.as_blob()?;
        let arr: [u8; 16] = b.try_into().map_err(|_| FromSqlError::InvalidBlobSize {
            expected_size: 16,
            blob_size: b.len(),
        })?;
        Ok(Id(arr))
    }
}

fn bad(what: &str, v: &str) -> Error {
    Error::Corrupt(format!("catalog has unknown {what} {v:?}"))
}

const SNAPSHOT_COLS: &str = "id, status, source_root, host, tool_version, started_at, \
    completed_at, note, manifest_hash, ext_manifest_hash, source_manifest_hash, record_unit, \
    entry_count, file_bytes, screened_out, label_pattern";

const ENTRY_COLS: &str = "id, snapshot_id, parent_id, name, path, kind, mode, mtime_ns, size, \
    content_hash, link_target, hardlink_group, status";

const CONTENT_COLS: &str = "hash, size, format, profile, unit_count";

const UNIT_COLS: &str = "hash, kind, raw_size, stored_size, compression, pack_id, pack_offset";

fn snapshot_from_row(r: &Row<'_>) -> Result<SnapshotRow> {
    let status: String = r.get(1)?;
    Ok(SnapshotRow {
        id: r.get(0)?,
        status: SnapshotStatus::parse(&status).ok_or_else(|| bad("snapshot status", &status))?,
        source_root: r.get(2)?,
        host: r.get(3)?,
        tool_version: r.get(4)?,
        started_at: r.get(5)?,
        completed_at: r.get(6)?,
        note: r.get(7)?,
        manifest_hash: r.get(8)?,
        ext_manifest_hash: r.get(9)?,
        source_manifest_hash: r.get(10)?,
        record_unit: r.get(11)?,
        entry_count: r.get(12)?,
        file_bytes: r.get(13)?,
        screened_out: r.get(14)?,
        label_pattern: r.get(15)?,
    })
}

fn entry_from_row(r: &Row<'_>) -> Result<EntryRow> {
    let kind: String = r.get(5)?;
    let status: String = r.get(12)?;
    Ok(EntryRow {
        id: r.get(0)?,
        snapshot_id: r.get(1)?,
        parent_id: r.get(2)?,
        name: r.get(3)?,
        path: r.get(4)?,
        kind: EntryKind::parse(&kind).ok_or_else(|| bad("entry kind", &kind))?,
        mode: r.get(6)?,
        mtime_ns: r.get(7)?,
        size: r.get(8)?,
        content_hash: r.get(9)?,
        link_target: r.get(10)?,
        hardlink_group: r.get(11)?,
        status: EntryStatus::parse(&status).ok_or_else(|| bad("entry status", &status))?,
    })
}

fn content_from_row(r: &Row<'_>) -> Result<ContentRow> {
    let format: Option<String> = r.get(2)?;
    let profile: String = r.get(3)?;
    let format = match format {
        Some(s) => Some(Format::from_str(&s).ok_or_else(|| bad("content format", &s))?),
        None => None,
    };
    Ok(ContentRow {
        hash: r.get(0)?,
        size: r.get(1)?,
        format,
        profile: ProfileKind::parse(&profile).ok_or_else(|| bad("content profile", &profile))?,
        unit_count: r.get(4)?,
    })
}

fn unit_from_row(r: &Row<'_>) -> Result<UnitRow> {
    let kind: String = r.get(1)?;
    let compression: String = r.get(4)?;
    Ok(UnitRow {
        hash: r.get(0)?,
        kind: UnitKind::parse(&kind).ok_or_else(|| bad("unit kind", &kind))?,
        raw_size: r.get(2)?,
        stored_size: r.get(3)?,
        compression: Compression::parse(&compression)
            .ok_or_else(|| bad("unit compression", &compression))?,
        pack_id: r.get(5)?,
        pack_offset: r.get(6)?,
    })
}

/// Repository-wide totals, as reported by `wmk stats`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RepoStats {
    pub snapshots: u64,
    pub entries: u64,
    pub contents: u64,
    pub units: u64,
    pub packs: u64,
    /// Sum of file sizes over every readable (ok/unstable) file entry in all snapshots.
    pub logical_bytes: u64,
    /// Sum of `content.size`.
    pub unique_bytes: u64,
    /// Sum of `unit.stored_size`.
    pub stored_bytes: u64,
}

pub struct Catalog {
    pub(crate) conn: Connection,
}

/// Opening an empty database file makes SQLite delete its `-wal`, which
/// may hold the only copy of committed rows: refuse instead.
fn refuse_empty_with_wal(path: &Path) -> Result<()> {
    let len = |p: &Path| std::fs::metadata(p).map(|m| m.len()).ok();
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    if len(path) == Some(0) && len(Path::new(&wal)).is_some_and(|n| n > 0) {
        return Err(Error::Corrupt(format!(
            "{} is empty but its -wal is not; run `wmk recover`, which keeps the -wal aside",
            crate::display::display_path(path)
        )));
    }
    Ok(())
}

impl Catalog {
    /// Open read-write, creating the schema in a fresh database.
    pub fn open(path: &Path) -> Result<Catalog> {
        refuse_empty_with_wal(path)?;
        let conn = Connection::open(path)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let cat = Catalog { conn };
        match cat.user_version()? {
            // The schema only runs on a new catalog, so one made by an older
            // build may lack indexes added since; add them. A deferred
            // transaction takes the write lock only if one is missing.
            v if schema::SUPPORTED_VERSIONS.contains(&v) => cat
                .conn
                .execute_batch(&format!("BEGIN;{}COMMIT;", schema::INDEX_SQL))?,
            0 => {
                let tables: i64 = cat.conn.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'",
                    [],
                    |r| r.get(0),
                )?;
                if tables != 0 {
                    return Err(Error::Corrupt(
                        "catalog has tables but user_version is 0".into(),
                    ));
                }
                cat.conn
                    .execute_batch(&format!("BEGIN IMMEDIATE;{}COMMIT;", schema::SCHEMA_SQL))?;
            }
            v => return Err(unsupported_version(v)),
        }
        Ok(cat)
    }

    /// Whether `path` holds no catalog that `open` would keep: the file is
    /// missing, empty, or a SQLite database with no schema (user_version 0
    /// and no tables), where `open` would create a fresh, empty catalog.
    /// A file that cannot be read as SQLite is not blank: `open` fails on it.
    pub fn is_blank(path: &Path) -> Result<bool> {
        match std::fs::metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(e) => return Err(Error::io(path, e)),
            Ok(m) if m.len() == 0 => return Ok(true),
            Ok(_) => {}
        }
        let blank = (|| -> rusqlite::Result<bool> {
            let conn = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            conn.busy_timeout(BUSY_TIMEOUT)?;
            let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            let tables: i64 =
                conn.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
            Ok(version == 0 && tables == 0)
        })();
        Ok(blank.unwrap_or(false))
    }

    /// Open an existing catalog read-only.
    pub fn open_readonly(path: &Path) -> Result<Catalog> {
        refuse_empty_with_wal(path)?;
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let cat = Catalog { conn };
        let v = cat.user_version()?;
        if !schema::SUPPORTED_VERSIONS.contains(&v) {
            return Err(unsupported_version(v));
        }
        Ok(cat)
    }

    /// Move the catalog to version 3 (adds `label_record`). Idempotent; the
    /// write lock is taken only when the catalog is below version 3.
    pub fn upgrade_to_v3(&self) -> Result<()> {
        if self.user_version()? >= 3 {
            return Ok(());
        }
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        let run = (|| -> Result<()> {
            // Another writer may have upgraded while this one waited.
            if self.user_version()? < 3 {
                self.conn.execute_batch(schema::V3_SQL)?;
            }
            Ok(())
        })();
        match run {
            Ok(()) => Ok(self.conn.execute_batch("COMMIT")?),
            Err(e) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    pub(crate) fn user_version(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?)
    }

    fn one<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        f: fn(&Row<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        let mut rows = stmt.query(params)?;
        match rows.next()? {
            Some(r) => Ok(Some(f(r)?)),
            None => Ok(None),
        }
    }

    fn all<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        f: fn(&Row<'_>) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        let mut rows = stmt.query(params)?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            out.push(f(r)?);
        }
        Ok(out)
    }

    fn exists(&self, sql: &str, h: &Hash32) -> Result<bool> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        Ok(stmt.query_row([h], |_| Ok(())).optional()?.is_some())
    }

    pub fn has_content(&self, h: &Hash32) -> Result<bool> {
        self.exists("SELECT 1 FROM content WHERE hash = ?1", h)
    }

    /// The content row exists and every one of its units is listed. A
    /// content of zero units (an empty file) is complete.
    pub fn content_complete(&self, h: &Hash32) -> Result<bool> {
        self.exists(
            "SELECT 1 FROM content c WHERE c.hash = ?1 AND \
             (SELECT COUNT(*) FROM content_unit cu WHERE cu.content_hash = c.hash) \
             >= c.unit_count",
            h,
        )
    }

    /// Contents referenced by the snapshot's entries that list fewer units
    /// than their `unit_count`.
    pub fn incomplete_contents(&self, snapshot: Id) -> Result<HashSet<Hash32>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT c.hash FROM content c \
             JOIN (SELECT DISTINCT content_hash FROM entry \
                   WHERE snapshot_id = ?1 AND content_hash IS NOT NULL) e \
               ON e.content_hash = c.hash \
             LEFT JOIN content_unit cu ON cu.content_hash = c.hash \
             GROUP BY c.hash HAVING COUNT(cu.seq) < c.unit_count",
        )?;
        let rows = stmt.query_map([snapshot], |r| r.get::<_, Hash32>(0))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn has_unit(&self, h: &Hash32) -> Result<bool> {
        self.exists("SELECT 1 FROM unit WHERE hash = ?1", h)
    }

    pub fn snapshot(&self, id: Id) -> Result<SnapshotRow> {
        self.one(
            &format!("SELECT {SNAPSHOT_COLS} FROM snapshot WHERE id = ?1"),
            [id],
            snapshot_from_row,
        )?
        .ok_or_else(|| Error::NotFound(format!("snapshot {id}")))
    }

    /// All snapshots, oldest first.
    pub fn snapshots(&self) -> Result<Vec<SnapshotRow>> {
        self.all(
            &format!("SELECT {SNAPSHOT_COLS} FROM snapshot ORDER BY started_at, id"),
            [],
            snapshot_from_row,
        )
    }

    /// Resolve `latest` (newest complete snapshot), a full UUID, or a hex
    /// prefix of at least 8 characters (hyphens ignored, case-insensitive).
    pub fn resolve_snapshot(&self, spec: &str) -> Result<Id> {
        if spec == "latest" {
            return self
                .one(
                    "SELECT id FROM snapshot WHERE status = 'complete' \
                     ORDER BY started_at DESC, id DESC LIMIT 1",
                    [],
                    |r| Ok(r.get::<_, Id>(0)?),
                )?
                .ok_or_else(|| Error::NotFound("no complete snapshot".into()));
        }
        let norm: String = spec
            .chars()
            .filter(|c| *c != '-')
            .collect::<String>()
            .to_lowercase();
        if norm.len() < 8 {
            return Err(Error::NotFound(format!(
                "snapshot prefix {spec:?} is too short (need at least 8 hex characters)"
            )));
        }
        if norm.len() > 32 || !norm.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::NotFound(format!("snapshot {spec:?}")));
        }
        let ids = self.all(
            "SELECT id FROM snapshot WHERE substr(lower(hex(id)), 1, ?1) = ?2 ORDER BY id",
            rusqlite::params![norm.len() as i64, norm],
            |r| Ok(r.get::<_, Id>(0)?),
        )?;
        match ids.len() {
            0 => Err(Error::NotFound(format!("snapshot {spec:?}"))),
            1 => Ok(ids[0]),
            n => Err(Error::Ambiguous(format!(
                "snapshot prefix {spec:?} matches {n} snapshots"
            ))),
        }
    }

    /// Children of `parent` (or the root entries when `None`), ordered by
    /// raw name bytes.
    pub fn children(&self, snapshot: Id, parent: Option<Id>) -> Result<Vec<EntryRow>> {
        self.all(
            &format!(
                "SELECT {ENTRY_COLS} FROM entry WHERE snapshot_id = ?1 AND parent_id IS ?2 \
                 ORDER BY name"
            ),
            rusqlite::params![snapshot, parent],
            entry_from_row,
        )
    }

    pub fn entry(&self, id: Id) -> Result<EntryRow> {
        self.one(
            &format!("SELECT {ENTRY_COLS} FROM entry WHERE id = ?1"),
            [id],
            entry_from_row,
        )?
        .ok_or_else(|| Error::NotFound(format!("entry {id}")))
    }

    pub fn entry_by_path(&self, snapshot: Id, path: &[u8]) -> Result<EntryRow> {
        self.one(
            &format!("SELECT {ENTRY_COLS} FROM entry WHERE snapshot_id = ?1 AND path = ?2"),
            rusqlite::params![snapshot, path],
            entry_from_row,
        )?
        .ok_or_else(|| {
            Error::NotFound(format!(
                "path {} in snapshot {snapshot}",
                display_bytes(path)
            ))
        })
    }

    pub fn content(&self, h: &Hash32) -> Result<ContentRow> {
        self.one(
            &format!("SELECT {CONTENT_COLS} FROM content WHERE hash = ?1"),
            [h],
            content_from_row,
        )?
        .ok_or_else(|| Error::NotFound(format!("content {h}")))
    }

    /// Units of a content, in `seq` order.
    pub fn content_units(&self, h: &Hash32) -> Result<Vec<UnitRow>> {
        self.all(
            "SELECT u.hash, u.kind, u.raw_size, u.stored_size, u.compression, u.pack_id, \
             u.pack_offset FROM content_unit cu JOIN unit u ON u.hash = cu.unit_hash \
             WHERE cu.content_hash = ?1 ORDER BY cu.seq",
            [h],
            unit_from_row,
        )
    }

    pub fn unit(&self, h: &Hash32) -> Result<UnitRow> {
        self.one(
            &format!("SELECT {UNIT_COLS} FROM unit WHERE hash = ?1"),
            [h],
            unit_from_row,
        )?
        .ok_or_else(|| Error::NotFound(format!("unit {h}")))
    }

    pub fn pack(&self, id: Id) -> Result<PackRow> {
        self.one(
            "SELECT id, size, sealed, blake3 FROM pack WHERE id = ?1",
            [id],
            |r| {
                Ok(PackRow {
                    id: r.get(0)?,
                    size: r.get(1)?,
                    sealed: r.get::<_, i64>(2)? != 0,
                    blake3: r.get(3)?,
                })
            },
        )?
        .ok_or_else(|| Error::NotFound(format!("pack {id}")))
    }

    /// Every file entry of `snapshot` in a hard-link group whose members do
    /// not all have the same content (the shared inode changed between
    /// their reads), ordered by group, then path.
    pub fn divergent_hardlink_members(&self, snapshot: Id) -> Result<Vec<EntryRow>> {
        self.all(
            &format!(
                "SELECT {ENTRY_COLS} FROM entry WHERE snapshot_id = ?1 AND kind = 'file' \
                 AND hardlink_group IN (SELECT hardlink_group FROM entry \
                 WHERE snapshot_id = ?1 AND kind = 'file' AND hardlink_group IS NOT NULL \
                 GROUP BY hardlink_group HAVING count(DISTINCT content_hash) > 1) \
                 ORDER BY hardlink_group, path"
            ),
            [snapshot],
            entry_from_row,
        )
    }

    pub fn entries_with_content(&self, h: &Hash32) -> Result<Vec<EntryRow>> {
        self.all(
            &format!("SELECT {ENTRY_COLS} FROM entry WHERE content_hash = ?1 ORDER BY id"),
            [h],
            entry_from_row,
        )
    }

    /// Repository totals; one aggregate query per field.
    pub fn stats(&self) -> Result<RepoStats> {
        let n = |sql: &str| -> Result<u64> {
            let v: i64 = self.conn.query_row(sql, [], |r| r.get(0))?;
            u64::try_from(v).map_err(|_| Error::Corrupt(format!("negative total from {sql}")))
        };
        Ok(RepoStats {
            snapshots: n("SELECT count(*) FROM snapshot")?,
            entries: n("SELECT count(*) FROM entry")?,
            contents: n("SELECT count(*) FROM content")?,
            units: n("SELECT count(*) FROM unit")?,
            packs: n("SELECT count(*) FROM pack")?,
            logical_bytes: n("SELECT coalesce(sum(size), 0) FROM entry \
                 WHERE kind = 'file' AND status IN ('ok', 'unstable')")?,
            unique_bytes: n("SELECT coalesce(sum(size), 0) FROM content")?,
            stored_bytes: n("SELECT coalesce(sum(stored_size), 0) FROM unit")?,
        })
    }

    pub fn xattrs(&self, entry: Id) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.all(
            "SELECT name, value FROM xattr WHERE entry_id = ?1 ORDER BY name",
            [entry],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    }

    /// Stream every entry of `snapshot`, ordered by path, without loading
    /// them all.
    pub fn for_each_entry(
        &self,
        snapshot: Id,
        mut f: impl FnMut(EntryRow) -> Result<()>,
    ) -> Result<()> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {ENTRY_COLS} FROM entry WHERE snapshot_id = ?1 ORDER BY path"
        ))?;
        let mut rows = stmt.query([snapshot])?;
        while let Some(r) = rows.next()? {
            f(entry_from_row(r)?)?;
        }
        Ok(())
    }

    /// Stream each distinct content referenced by `snapshot`: its row and
    /// its unit hashes in `seq` order. Only one content's unit list is held
    /// at a time.
    pub fn for_each_snapshot_content(
        &self,
        snapshot: Id,
        mut f: impl FnMut(ContentRow, Vec<Hash32>) -> Result<()>,
    ) -> Result<()> {
        // LEFT JOIN: an empty file's content has no units but is still listed.
        // Columns 0..5 are CONTENT_COLS, so `content_from_row` applies.
        let mut stmt = self.conn.prepare(
            "SELECT c.hash, c.size, c.format, c.profile, c.unit_count, cu.unit_hash \
             FROM content c LEFT JOIN content_unit cu ON cu.content_hash = c.hash \
             WHERE c.hash IN (SELECT content_hash FROM entry \
             WHERE snapshot_id = ?1 AND content_hash IS NOT NULL) \
             ORDER BY c.hash, cu.seq",
        )?;
        let mut rows = stmt.query([snapshot])?;
        let mut cur: Option<(ContentRow, Vec<Hash32>)> = None;
        while let Some(r) = rows.next()? {
            let unit: Option<Hash32> = r.get(5)?;
            let hash: Hash32 = r.get(0)?;
            match &mut cur {
                Some((c, units)) if c.hash == hash => units.extend(unit),
                _ => {
                    let next = (content_from_row(r)?, unit.into_iter().collect());
                    if let Some((c, units)) = cur.replace(next) {
                        f(c, units)?;
                    }
                }
            }
        }
        if let Some((c, units)) = cur {
            f(c, units)?;
        }
        Ok(())
    }

    /// Stream every xattr row of `snapshot`'s entries as
    /// `(entry, name, value)`, ordered by entry id then name.
    pub fn for_each_snapshot_xattr(
        &self,
        snapshot: Id,
        mut f: impl FnMut(Id, Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let mut stmt = self.conn.prepare(
            "SELECT x.entry_id, x.name, x.value FROM xattr x \
             JOIN entry e ON e.id = x.entry_id WHERE e.snapshot_id = ?1 \
             ORDER BY x.entry_id, x.name",
        )?;
        let mut rows = stmt.query([snapshot])?;
        while let Some(r) = rows.next()? {
            f(r.get(0)?, r.get(1)?, r.get(2)?)?;
        }
        Ok(())
    }

    /// Insert or replace a snapshot row directly (autocommit), for writes made
    /// after the writer thread has finished. Same SQL as
    /// `CatalogOp::UpsertSnapshot`.
    pub fn upsert_snapshot(&self, s: &SnapshotRow) -> Result<()> {
        writer::upsert_snapshot(&self.conn, s)
    }

    /// `upsert_snapshot`, durable against power loss once it returns.
    ///
    /// The catalog runs WAL with `synchronous=NORMAL`, under which the last
    /// commits before a power cut may roll back. This switches the
    /// connection to `synchronous=FULL` first, so the commit fsyncs the WAL.
    /// Ingest marks a snapshot complete with it: a run that exits 0 never
    /// loses its `complete` row.
    pub fn upsert_snapshot_durable(&self, s: &SnapshotRow) -> Result<()> {
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        writer::upsert_snapshot(&self.conn, s)
    }
}

fn unsupported_version(v: i64) -> Error {
    Error::Corrupt(format!(
        "unsupported catalog user_version {v} (this build supports {:?})",
        schema::SUPPORTED_VERSIONS
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SQLite deletes the `-wal` of an empty database file on any open, so
    /// both opens refuse one rather than lose rows that may exist only there.
    #[test]
    fn empty_file_with_a_wal_is_refused_and_the_wal_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("catalog.sqlite");
        let wal = tmp.path().join("catalog.sqlite-wal");
        std::fs::write(&path, b"").unwrap();
        std::fs::write(&wal, b"wal bytes").unwrap();
        assert!(matches!(
            Catalog::open_readonly(&path),
            Err(Error::Corrupt(_))
        ));
        assert!(matches!(Catalog::open(&path), Err(Error::Corrupt(_))));
        assert_eq!(std::fs::read(&wal).unwrap(), b"wal bytes");
        // An empty -wal is nothing to lose: the file is a new catalog.
        std::fs::write(&wal, b"").unwrap();
        Catalog::open(&path).unwrap();
    }

    fn index_names(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Catalogs made before 0.3.0 lack the indexes 0.3.0 added; the schema
    /// only runs on a new catalog, so `open` adds the missing ones. The
    /// catalog keeps its version: the indexes change no format.
    #[test]
    fn open_adds_missing_indexes_to_an_existing_catalog() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("catalog.sqlite");
        let expected = index_names(&Catalog::open(&path).unwrap().conn);
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "DROP INDEX entry_parent; DROP INDEX screen_hit_snapshot; \
                 DROP INDEX screen_hit_entry; PRAGMA user_version = 1;",
            )
            .unwrap();
            assert_eq!(index_names(&conn).len(), expected.len() - 3);
        }
        let cat = Catalog::open(&path).unwrap();
        assert_eq!(index_names(&cat.conn), expected);
        assert_eq!(cat.user_version().unwrap(), 1);
    }

    /// With every index present, `open` writes nothing, so it does not wait
    /// for another connection's write transaction.
    #[test]
    fn open_with_every_index_present_takes_no_write_lock() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("catalog.sqlite");
        drop(Catalog::open(&path).unwrap());
        let writer = Connection::open(&path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        let start = std::time::Instant::now();
        Catalog::open(&path).unwrap();
        assert!(start.elapsed() < BUSY_TIMEOUT / 2, "{:?}", start.elapsed());
        writer.execute_batch("COMMIT").unwrap();
    }

    /// `open_readonly` never adds indexes: it must not write.
    #[test]
    fn open_readonly_leaves_missing_indexes_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("catalog.sqlite");
        let all = index_names(&Catalog::open(&path).unwrap().conn).len();
        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP INDEX entry_parent")
            .unwrap();
        let cat = Catalog::open_readonly(&path).unwrap();
        assert_eq!(index_names(&cat.conn).len(), all - 1);
    }

    #[test]
    fn durable_upsert_commits_with_synchronous_full() {
        let tmp = tempfile::tempdir().unwrap();
        let cat = Catalog::open(&tmp.path().join("c.sqlite")).unwrap();
        let sync = |c: &Catalog| -> i64 {
            c.conn
                .query_row("PRAGMA synchronous", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(sync(&cat), 1, "NORMAL by default");
        let row = SnapshotRow {
            id: Id::new_v7(),
            status: SnapshotStatus::Complete,
            source_root: b"/src".to_vec(),
            host: "h".into(),
            tool_version: "0".into(),
            started_at: 1,
            completed_at: Some(2),
            note: None,
            manifest_hash: None,
            ext_manifest_hash: None,
            source_manifest_hash: None,
            record_unit: None,
            entry_count: None,
            file_bytes: None,
            screened_out: 0,
            label_pattern: None,
        };
        cat.upsert_snapshot_durable(&row).unwrap();
        assert_eq!(sync(&cat), 2, "FULL");
        assert_eq!(cat.snapshot(row.id).unwrap(), row);
    }
}
