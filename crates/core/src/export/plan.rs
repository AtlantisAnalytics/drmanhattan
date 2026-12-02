//! Export planning: which contents are exported, under which folder and
//! name, and which `labels.csv` rows describe them.
//!
//! The catalog does the selecting and grouping (an index on `label(scheme,
//! value)` finds the matches, one on `entry(content_hash)` the other
//! entries of each planned content), so memory holds only the planned files
//! and their label lines, never the whole repository (Ruling 6).

use crate::catalog::Catalog;
use crate::display::display_bytes;
use crate::error::{Error, Result};
use crate::ids::{Hash32, Id};
use crate::model::SnapshotStatus;
use rusqlite::types::Value;
use std::collections::{HashMap, HashSet};
use unicode_normalization::UnicodeNormalization;

/// Content formats exported without `--all-files`.
pub const IMAGE_FORMATS: [&str; 6] = ["jpeg", "png", "webp", "gif", "avif", "heic"];

/// File names that are OS trash, never exported.
const TRASH_NAMES: [&[u8]; 4] = [b".DS_Store", b"Thumbs.db", b"ehthumbs.db", b"desktop.ini"];

/// Directory names whose contents are OS trash, never exported.
const TRASH_DIRS: [&[u8]; 4] = [b".Spotlight-V100", b".Trashes", b".fseventsd", b"__MACOSX"];

/// Names the export writes at the top of its destination; no class folder
/// may take them.
const RESERVED_TOP: [&str; 2] = ["labels.csv", "export.json"];

/// One `--label scheme=value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selector {
    pub scheme: String,
    pub value: String,
}

impl Selector {
    /// Parse `scheme=value`, split at the first `=`; both sides must be
    /// non-empty.
    pub fn parse(s: &str) -> Result<Selector> {
        match s.split_once('=') {
            Some((scheme, value)) if !scheme.is_empty() && !value.is_empty() => Ok(Selector {
                scheme: scheme.to_string(),
                value: value.to_string(),
            }),
            _ => Err(Error::Config(format!(
                "bad label selector {:?}: expected scheme=value",
                display_bytes(s.as_bytes())
            ))),
        }
    }
}

impl std::fmt::Display for Selector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}={}", self.scheme, self.value)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExportOptions {
    /// In command-line order; the order decides each content's folder.
    pub selectors: Vec<Selector>,
    /// Snapshots in scope; empty means every `complete` and `damaged` one.
    pub snapshots: Vec<Id>,
    /// Keep every format, not only images (OS trash is still left out).
    pub all_files: bool,
    pub workers: usize,
}

/// One content to write, at `rel_path` inside the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedFile {
    pub rel_path: Vec<u8>,
    pub content: Hash32,
    /// Mode and mtime of the entry that named the file.
    pub mode: u32,
    pub mtime_ns: i64,
}

/// One `labels.csv` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelLine {
    /// The planned path; `None` when the content could not be written.
    pub file: Option<Vec<u8>>,
    pub scheme: String,
    pub value: String,
    pub snapshot: Id,
    /// The snapshot's note, or its source root as displayed.
    pub dataset: String,
    pub original_path: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportPlan {
    /// Grouped by folder (in selector order), then by naming entry.
    pub files: Vec<PlannedFile>,
    /// Sorted by `(file, snapshot, original_path, scheme)`.
    pub lines: Vec<LabelLine>,
    /// Selected file entries left out because their content is not an image.
    pub excluded_non_image: u64,
    /// Selected file entries left out as OS trash.
    pub excluded_trash: u64,
    /// Selectors that no file entry in scope carries.
    pub unmatched: Vec<Selector>,
    /// The snapshots in scope, sorted.
    pub snapshots: Vec<Id>,
}

/// Whether the file at snapshot-relative `path` is OS trash: a trash file
/// name, an AppleDouble `._` name, or anything under a trash directory.
pub fn is_trash(path: &[u8]) -> bool {
    let mut parts: Vec<&[u8]> = path.split(|&b| b == b'/').collect();
    let name = parts.pop().unwrap_or_default();
    TRASH_NAMES.contains(&name)
        || name.starts_with(b"._")
        || parts.iter().any(|d| TRASH_DIRS.contains(d))
}

/// The form names are compared in: NFC of the lowercased name, with
/// invalid UTF-8 replaced. Lowercasing is per character, as APFS folds:
/// `str::to_lowercase` would turn a word-final `Σ` into `ς`, so `ΟΔΟΣ`
/// and `οδοσ`, one name on APFS, would not clash.
pub fn fold(name: &[u8]) -> String {
    String::from_utf8_lossy(name)
        .chars()
        .flat_map(char::to_lowercase)
        .nfc()
        .collect()
}

fn hex8(h: &Hash32) -> String {
    h.to_hex()[..8].to_string()
}

/// SQL text with numbered parameters collected alongside.
#[derive(Default)]
struct Params(Vec<Value>);

impl Params {
    fn bind(&mut self, v: Value) -> String {
        self.0.push(v);
        format!("?{}", self.0.len())
    }
}

/// The `scope(id)` CTE body for `opts`, binding any named snapshots.
fn scope_cte(snapshots: &[Id], p: &mut Params) -> String {
    if snapshots.is_empty() {
        format!(
            "scope(id) AS (SELECT id FROM snapshot WHERE status IN ('{}', '{}'))",
            SnapshotStatus::Complete.as_str(),
            SnapshotStatus::Damaged.as_str()
        )
    } else {
        let rows: Vec<String> = snapshots
            .iter()
            .map(|id| format!("({})", p.bind(Value::Blob(id.as_bytes().to_vec()))))
            .collect();
        format!("scope(id) AS (VALUES {})", rows.join(", "))
    }
}

/// File entries that hold readable content.
const READABLE: &str = "e.kind = 'file' AND e.status IN ('ok', 'unstable')";

/// The snapshots in scope and their `dataset` names.
fn scope(cat: &Catalog, opts: &ExportOptions) -> Result<(Vec<Id>, HashMap<Id, String>)> {
    let dataset = |note: Option<String>, root: &[u8]| note.unwrap_or_else(|| display_bytes(root));
    let mut datasets = HashMap::new();
    let mut named = Vec::new();
    if opts.snapshots.is_empty() {
        let mut p = Params::default();
        let sql = format!(
            "WITH {} SELECT s.id, s.note, s.source_root FROM snapshot s JOIN scope ON scope.id = s.id",
            scope_cte(&[], &mut p)
        );
        let mut stmt = cat.conn.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let id: Id = r.get(0)?;
            let root: Vec<u8> = r.get(2)?;
            datasets.insert(id, dataset(r.get(1)?, &root));
        }
    } else {
        for &id in &opts.snapshots {
            if datasets.contains_key(&id) {
                continue;
            }
            let snap = cat.snapshot(id)?;
            if !matches!(
                snap.status,
                SnapshotStatus::Complete | SnapshotStatus::Damaged
            ) {
                return Err(Error::NotFound(format!(
                    "complete or damaged snapshot {id} (it is {})",
                    snap.status.as_str()
                )));
            }
            datasets.insert(id, dataset(snap.note, &snap.source_root));
            named.push(id);
        }
    }
    Ok((named, datasets))
}

/// A content's naming entry and its chosen selector.
struct Chosen {
    content: Hash32,
    ord: usize,
    started_at: i64,
    path: Vec<u8>,
    name: Vec<u8>,
    mode: u32,
    mtime_ns: i64,
}

fn nothing() -> Error {
    Error::Config("nothing to export: no file matches the selectors".into())
}

/// Plan an export: see the module doc and the spec's `wmk export` section.
pub fn plan(cat: &Catalog, opts: &ExportOptions) -> Result<ExportPlan> {
    if opts.selectors.is_empty() {
        return Err(nothing());
    }
    let (named, datasets) = scope(cat, opts)?;
    let mut out = ExportPlan {
        unmatched: unmatched(cat, opts, &named)?,
        ..ExportPlan::default()
    };
    let chosen = choose(cat, opts, &named, &mut out)?;
    if chosen.is_empty() {
        return Err(nothing());
    }
    out.files = name_files(opts, chosen)?;
    out.lines = label_lines(cat, &named, &datasets, &out.files)?;
    out.snapshots = datasets.into_keys().collect();
    out.snapshots.sort();
    Ok(out)
}

/// Selectors that no readable file entry in scope carries.
fn unmatched(cat: &Catalog, opts: &ExportOptions, named: &[Id]) -> Result<Vec<Selector>> {
    let mut missing = Vec::new();
    for sel in &opts.selectors {
        let mut p = Params::default();
        let cte = scope_cte(named, &mut p);
        let sql = format!(
            "WITH {cte} SELECT EXISTS(SELECT 1 FROM label l \
             JOIN entry e ON e.id = l.entry_id JOIN scope ON scope.id = e.snapshot_id \
             WHERE l.scheme = {} AND l.value = {} AND {READABLE})",
            p.bind(Value::Text(sel.scheme.clone())),
            p.bind(Value::Text(sel.value.clone())),
        );
        let found: bool = cat
            .conn
            .query_row(&sql, rusqlite::params_from_iter(p.0), |r| r.get(0))?;
        if !found {
            missing.push(sel.clone());
        }
    }
    Ok(missing)
}

/// Pick each selected content's selector and naming entry, counting the
/// entries left out. Rows come one per matching entry, with the entry's
/// first matching selector, ordered so that the first eligible row of each
/// content is its naming entry.
fn choose(
    cat: &Catalog,
    opts: &ExportOptions,
    named: &[Id],
    out: &mut ExportPlan,
) -> Result<Vec<Chosen>> {
    let mut p = Params::default();
    let cte = scope_cte(named, &mut p);
    let sel_rows: Vec<String> = opts
        .selectors
        .iter()
        .enumerate()
        .map(|(i, s)| {
            format!(
                "({}, {}, {})",
                p.bind(Value::Integer(i as i64)),
                p.bind(Value::Text(s.scheme.clone())),
                p.bind(Value::Text(s.value.clone()))
            )
        })
        .collect();
    let sql = format!(
        "WITH {cte}, sel(ord, scheme, value) AS (VALUES {}), \
         m AS (SELECT l.entry_id AS id, MIN(sel.ord) AS ord FROM sel \
               JOIN label l ON l.scheme = sel.scheme AND l.value = sel.value \
               GROUP BY l.entry_id) \
         SELECT e.content_hash, m.ord, s.started_at, e.path, e.name, e.mode, e.mtime_ns, c.format \
         FROM m JOIN entry e ON e.id = m.id \
         JOIN scope ON scope.id = e.snapshot_id \
         JOIN snapshot s ON s.id = e.snapshot_id \
         JOIN content c ON c.hash = e.content_hash \
         WHERE {READABLE} \
         ORDER BY e.content_hash, m.ord, s.started_at, e.path, e.snapshot_id",
        sel_rows.join(", ")
    );
    let mut stmt = cat.conn.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(p.0))?;
    let mut chosen: Vec<Chosen> = Vec::new();
    while let Some(r) = rows.next()? {
        let content: Hash32 = r.get(0)?;
        let path: Vec<u8> = r.get(3)?;
        if is_trash(&path) {
            out.excluded_trash += 1;
            continue;
        }
        let format: Option<String> = r.get(7)?;
        if !opts.all_files && !format.is_some_and(|f| IMAGE_FORMATS.contains(&f.as_str())) {
            out.excluded_non_image += 1;
            continue;
        }
        if chosen.last().is_some_and(|c| c.content == content) {
            continue;
        }
        let ord: i64 = r.get(1)?;
        chosen.push(Chosen {
            content,
            ord: ord as usize,
            started_at: r.get(2)?,
            path,
            name: r.get(4)?,
            mode: r.get(5)?,
            mtime_ns: r.get(6)?,
        });
    }
    Ok(chosen)
}

/// Mark `name`'s folded form taken, giving `fallbacks` in turn if it is
/// already taken.
fn claim(
    taken: &mut HashSet<String>,
    name: Vec<u8>,
    fallbacks: impl IntoIterator<Item = Vec<u8>>,
) -> Option<Vec<u8>> {
    std::iter::once(name)
        .chain(fallbacks)
        .find(|n| taken.insert(fold(n)))
}

/// Give every chosen content its folder and file name.
fn name_files(opts: &ExportOptions, mut chosen: Vec<Chosen>) -> Result<Vec<PlannedFile>> {
    // Folders, claimed in selector order by the selectors in use. Selectors
    // with the same value share a folder.
    let mut used = vec![false; opts.selectors.len()];
    for c in &chosen {
        used[c.ord] = true;
    }
    let mut taken: HashSet<String> = RESERVED_TOP.iter().map(|n| fold(n.as_bytes())).collect();
    let mut by_value: HashMap<&str, usize> = HashMap::new();
    let mut folders: Vec<Vec<u8>> = Vec::new();
    let mut folder_of = vec![usize::MAX; opts.selectors.len()];
    for (ord, sel) in opts.selectors.iter().enumerate() {
        if !used[ord] {
            continue;
        }
        if let Some(&i) = by_value.get(sel.value.as_str()) {
            folder_of[ord] = i;
            continue;
        }
        let h = Hash32::of(sel.value.as_bytes());
        let suffixed = |tail: String| format!("{}-{tail}", sel.value).into_bytes();
        let name = claim(
            &mut taken,
            sel.value.clone().into_bytes(),
            [suffixed(hex8(&h)), suffixed(h.to_hex())],
        )
        .ok_or_else(|| {
            Error::Config(format!(
                "cannot name an export folder for label {}: every candidate is taken",
                display_bytes(sel.to_string().as_bytes())
            ))
        })?;
        by_value.insert(&sel.value, folders.len());
        folder_of[ord] = folders.len();
        folders.push(name);
    }

    // Files, claimed per folder by naming entry.
    chosen.sort_by(|a, b| {
        (folder_of[a.ord], a.started_at, &a.path, a.content).cmp(&(
            folder_of[b.ord],
            b.started_at,
            &b.path,
            b.content,
        ))
    });
    let mut files = Vec::with_capacity(chosen.len());
    let mut names: Vec<HashSet<String>> = vec![HashSet::new(); folders.len()];
    for c in chosen {
        let folder = folder_of[c.ord];
        let prefixed = |p: String| [p.as_bytes(), b"-", &c.name].concat();
        let name = claim(
            &mut names[folder],
            c.name.clone(),
            [prefixed(hex8(&c.content)), prefixed(c.content.to_hex())],
        )
        .ok_or_else(|| {
            Error::Config(format!(
                "cannot name exported file {}: every candidate is taken",
                display_bytes(&c.path)
            ))
        })?;
        files.push(PlannedFile {
            rel_path: [&folders[folder][..], b"/", &name].concat(),
            content: c.content,
            mode: c.mode,
            mtime_ns: c.mtime_ns,
        });
    }
    Ok(files)
}

/// Every label of every readable, non-trash entry in scope whose content is
/// planned.
fn label_lines(
    cat: &Catalog,
    named: &[Id],
    datasets: &HashMap<Id, String>,
    files: &[PlannedFile],
) -> Result<Vec<LabelLine>> {
    let mut p = Params::default();
    let content = p.bind(Value::Null);
    let cte = scope_cte(named, &mut p);
    let sql = format!(
        "WITH {cte} SELECT e.snapshot_id, e.path, l.scheme, l.value FROM entry e \
         JOIN scope ON scope.id = e.snapshot_id JOIN label l ON l.entry_id = e.id \
         WHERE e.content_hash = {content} AND {READABLE}"
    );
    let mut stmt = cat.conn.prepare(&sql)?;
    let mut lines = Vec::new();
    for f in files {
        p.0[0] = Value::Blob(f.content.0.to_vec());
        let mut rows = stmt.query(rusqlite::params_from_iter(p.0.iter()))?;
        while let Some(r) = rows.next()? {
            let original_path: Vec<u8> = r.get(1)?;
            if is_trash(&original_path) {
                continue;
            }
            let snapshot: Id = r.get(0)?;
            let dataset = datasets
                .get(&snapshot)
                .cloned()
                .ok_or_else(|| Error::Corrupt(format!("snapshot {snapshot} left scope")))?;
            lines.push(LabelLine {
                file: Some(f.rel_path.clone()),
                scheme: r.get(2)?,
                value: r.get(3)?,
                snapshot,
                dataset,
                original_path,
            });
        }
    }
    lines.sort_by(|a, b| {
        (&a.file, a.snapshot, &a.original_path, &a.scheme).cmp(&(
            &b.file,
            b.snapshot,
            &b.original_path,
            &b.scheme,
        ))
    });
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trash() {
        for p in [
            &b".DS_Store"[..],
            b"cat/.DS_Store",
            b"cat/Thumbs.db",
            b"ehthumbs.db",
            b"a/b/desktop.ini",
            b"cat/._x.jpg",
            b"__MACOSX/cat/x.jpg",
            b"cat/.Spotlight-V100/x",
            b".Trashes/x.jpg",
            b"a/.fseventsd/b/c",
        ] {
            assert!(is_trash(p), "{}", display_bytes(p));
        }
        for p in [
            &b"cat/x.jpg"[..],
            b"cat/_x.jpg",
            b"cat/.ds_store",
            b"cat/__MACOSX",
            b"cat/x.DS_Store",
            b"a__MACOSX/x.jpg",
        ] {
            assert!(!is_trash(p), "{}", display_bytes(p));
        }
    }

    #[test]
    fn fold_case_and_normalization() {
        assert_eq!(fold(b"IMG_1.JPG"), fold(b"img_1.jpg"));
        assert_eq!(fold("\u{e9}".as_bytes()), fold("e\u{301}".as_bytes()));
        assert_eq!(fold("E\u{301}".as_bytes()), "\u{e9}");
        assert_eq!(fold(b"a\xffb"), "a\u{fffd}b");
        // Per character: `str::to_lowercase` would give a final sigma here.
        assert_eq!(fold("ΟΔΟΣ_1.jpg".as_bytes()), fold("οδοσ_1.jpg".as_bytes()));
        assert_eq!(fold("ΟΔΟΣ".as_bytes()), "οδοσ");
    }
}
