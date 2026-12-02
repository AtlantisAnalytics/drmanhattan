//! Writing `label` rows for a snapshot from a folder pattern.

use super::{LabelPattern, PathMatch};
use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::ids::Id;
use rusqlite::Connection;

/// What a labelling pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LabelStats {
    /// File entries that received at least one label row.
    pub labelled_files: u64,
    /// Paths of file entries a directory component of which is not UTF-8,
    /// sorted bytewise. They get no label rows.
    pub not_utf8: Vec<Vec<u8>>,
}

/// Replace the snapshot's labels: delete its `label` rows, set its
/// `label_pattern`, and insert a row per capture of every file entry.
/// `None` clears the labels and the pattern. One transaction.
pub fn replace_labels(
    cat: &Catalog,
    snapshot: Id,
    pattern: Option<&LabelPattern>,
) -> Result<LabelStats> {
    let conn = &cat.conn;
    conn.execute_batch("BEGIN IMMEDIATE")?;
    match replace_labels_in(conn, snapshot, pattern) {
        Ok(stats) => {
            conn.execute_batch("COMMIT")?;
            Ok(stats)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// [`replace_labels`] inside a transaction the caller manages.
pub(crate) fn replace_labels_in(
    conn: &Connection,
    snapshot: Id,
    pattern: Option<&LabelPattern>,
) -> Result<LabelStats> {
    conn.execute(
        "DELETE FROM label WHERE entry_id IN (SELECT id FROM entry WHERE snapshot_id = ?1)",
        [&snapshot],
    )?;
    let text = pattern.map(|p| p.to_string());
    let changed = conn.execute(
        "UPDATE snapshot SET label_pattern = ?2 WHERE id = ?1",
        rusqlite::params![&snapshot, text],
    )?;
    if changed == 0 {
        return Err(Error::NotFound(format!("snapshot {snapshot}")));
    }
    let mut stats = LabelStats::default();
    let Some(pattern) = pattern else {
        return Ok(stats);
    };
    let mut files = conn.prepare(
        "SELECT id, path FROM entry WHERE snapshot_id = ?1 AND kind = 'file' ORDER BY path",
    )?;
    let mut insert =
        conn.prepare("INSERT INTO label(entry_id, scheme, value) VALUES (?1, ?2, ?3)")?;
    let mut rows = files.query([&snapshot])?;
    while let Some(row) = rows.next()? {
        let id: Id = row.get(0)?;
        let path: Vec<u8> = row.get(1)?;
        match pattern.match_path(&path) {
            PathMatch::NoMatch => {}
            PathMatch::NotUtf8 { .. } => stats.not_utf8.push(path),
            PathMatch::Labels(pairs) => {
                for (scheme, value) in &pairs {
                    insert.execute(rusqlite::params![&id, scheme, value])?;
                }
                if !pairs.is_empty() {
                    stats.labelled_files += 1;
                }
            }
        }
    }
    stats.not_utf8.sort();
    Ok(stats)
}
