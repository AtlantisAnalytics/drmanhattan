//! Export writing: carry out an [`ExportPlan`] the way restore writes a
//! snapshot.
//!
//! Nothing is written until the checks pass (the destination must not
//! exist, its parent must be a directory, and the planned bytes must fit).
//! Everything is then built in `<dest>.wmk-partial-<id>` (folders at
//! `0o700`), every unit and every whole file is checked against its BLAKE3,
//! and the partial directory is renamed into place at the end. A content
//! that cannot be read back intact is skipped and reported; any other
//! failure stops the export and leaves the partial directory for inspection.
//!
//! Every file and folder is created exactly once (`create_new`, and a
//! non-recursive `mkdir`), so a name clash the planner's folding missed
//! fails loudly instead of overwriting another file.

use crate::catalog::Catalog;
use crate::display::{display_bytes, display_path};
use crate::error::{Error, Result};
use crate::export::plan::{ExportOptions, ExportPlan, LabelLine, PlannedFile, Selector};
use crate::ids::Id;
use crate::model::UnitRow;
use crate::pack::fsync_dir;
use crate::repo::Repo;
use crate::restore::{exists, file_time, locate, partial_path, rename_into_place};
use crate::unitread::{UnitReader, DEFAULT_CACHE_BYTES};
use crate::verify::worker_count;
use rayon::prelude::*;
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::ffi::OsStr;
use std::fs::{self, DirBuilder, File, OpenOptions, Permissions};
use std::io::{BufWriter, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// The `labels.csv` header row.
pub const CSV_HEADER: &str = "file,scheme,value,snapshot,dataset,original_path";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportReport {
    /// Files written, and their bytes.
    pub files: u64,
    pub bytes: u64,
    /// Rows in `labels.csv`, the header not counted.
    pub label_lines: u64,
    /// Written files whose labels come from more than one dataset.
    pub multi_dataset_files: u64,
    pub excluded_non_image: u64,
    pub excluded_trash: u64,
    /// Selectors that no file entry in scope carries.
    pub unmatched: Vec<Selector>,
    /// `(planned path, reason)` of each content that could not be read back
    /// intact and was skipped, sorted by path.
    pub unreadable: Vec<(Vec<u8>, String)>,
    pub elapsed_ms: u64,
}

/// A checked destination: its canonical parent and absolute path.
pub(crate) struct Target {
    parent: PathBuf,
    dest: PathBuf,
}

impl Target {
    /// `dest` must not exist; its parent must exist and be a directory.
    pub(crate) fn check(dest: &Path) -> Result<Target> {
        let (parent, dest) = locate(dest)?;
        if !parent.is_dir() {
            return Err(Error::Config(format!(
                "destination parent is not a directory: {}",
                display_path(&parent)
            )));
        }
        if exists(&dest)? {
            return Err(Error::Config(format!(
                "destination exists: {}",
                display_path(&dest)
            )));
        }
        Ok(Target { parent, dest })
    }
}

/// One planned file to write.
struct Job {
    /// Index into the plan's files.
    file: usize,
    size: u64,
    /// The content's units in order, or why it cannot be read.
    units: std::result::Result<Vec<UnitRow>, String>,
}

/// What `build` returns: the report's counts.
#[derive(Debug)]
struct Built {
    files: u64,
    bytes: u64,
    label_lines: u64,
    multi_dataset_files: u64,
    unreadable: Vec<(Vec<u8>, String)>,
}

/// Write `plan` to `target`. See the module doc.
pub(crate) fn write(
    repo: &Repo,
    cat: &Catalog,
    target: &Target,
    opts: &ExportOptions,
    mut plan: ExportPlan,
    started: Instant,
) -> Result<ExportReport> {
    let jobs = jobs(cat, &plan.files)?;
    let need: u64 = jobs.iter().map(|j| j.size).sum();
    let free = fs4::available_space(&target.parent).map_err(|e| Error::io(&target.parent, e))?;
    if free < need {
        return Err(Error::Config(format!(
            "not enough free space in {}: the export needs {need} bytes, {free} are available",
            display_path(&target.parent)
        )));
    }

    let partial = partial_path(&target.dest, Id::new_v7());
    DirBuilder::new()
        .mode(0o700)
        .create(&partial)
        .map_err(|e| Error::io(&partial, e))?;
    let built = build(repo, &partial, opts, &mut plan, jobs)
        .and_then(|b| rename_into_place(&partial, &target.dest).map(|()| b))
        .map_err(|e| Error::PartialLeft {
            partial: partial.clone(),
            source: Box::new(e),
        })?;
    fsync_dir(&target.parent)?;

    Ok(ExportReport {
        files: built.files,
        bytes: built.bytes,
        label_lines: built.label_lines,
        multi_dataset_files: built.multi_dataset_files,
        excluded_non_image: plan.excluded_non_image,
        excluded_trash: plan.excluded_trash,
        unmatched: plan.unmatched,
        unreadable: built.unreadable,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}

/// Look up each planned content's size and units, in pack order (empty
/// contents first) so the workers read packs mostly front to back.
fn jobs(cat: &Catalog, files: &[PlannedFile]) -> Result<Vec<Job>> {
    let mut jobs = Vec::with_capacity(files.len());
    for (i, f) in files.iter().enumerate() {
        let row = cat.content(&f.content)?;
        let units = cat.content_units(&f.content)?;
        let have = units.len() as i64;
        jobs.push(Job {
            file: i,
            size: u64::try_from(row.size).unwrap_or(0),
            units: if have == row.unit_count {
                Ok(units)
            } else {
                Err(format!(
                    "missing {} of {} units",
                    row.unit_count - have,
                    row.unit_count
                ))
            },
        });
    }
    jobs.sort_by_key(|j| {
        j.units
            .as_ref()
            .ok()
            .and_then(|u| u.first())
            .map(|u| (u.pack_id, u.pack_offset))
    });
    Ok(jobs)
}

/// The folder part of a planned path (everything before the last `/`).
fn folder(rel_path: &[u8]) -> Option<&[u8]> {
    rel_path
        .iter()
        .rposition(|&b| b == b'/')
        .map(|i| &rel_path[..i])
}

/// Everything between creating the partial directory and renaming it.
fn build(
    repo: &Repo,
    partial: &Path,
    opts: &ExportOptions,
    plan: &mut ExportPlan,
    jobs: Vec<Job>,
) -> Result<Built> {
    let at = |rel: &[u8]| partial.join(OsStr::from_bytes(rel));
    let folders: BTreeSet<&[u8]> = plan
        .files
        .iter()
        .filter_map(|f| folder(&f.rel_path))
        .collect();
    for f in &folders {
        let p = at(f);
        DirBuilder::new()
            .mode(0o700)
            .create(&p)
            .map_err(|e| Error::io(&p, e))?;
    }

    let reader = UnitReader::new(repo, DEFAULT_CACHE_BYTES);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(worker_count(opts.workers))
        .build()
        .map_err(|e| Error::Config(format!("cannot start worker threads: {e}")))?;
    let outcomes: Vec<Option<String>> = pool.install(|| {
        jobs.par_iter()
            .map(|j| {
                write_file(
                    &reader,
                    &at(&plan.files[j.file].rel_path),
                    &plan.files[j.file],
                    j,
                )
            })
            .collect::<Result<_>>()
    })?;

    let mut built = Built {
        files: 0,
        bytes: 0,
        label_lines: plan.lines.len() as u64,
        multi_dataset_files: 0,
        unreadable: Vec::new(),
    };
    for (job, outcome) in jobs.iter().zip(outcomes) {
        match outcome {
            None => {
                built.files += 1;
                built.bytes += job.size;
            }
            Some(reason) => built
                .unreadable
                .push((plan.files[job.file].rel_path.clone(), reason)),
        }
    }
    built.unreadable.sort();

    clear_unreadable(&mut plan.lines, &built.unreadable);
    built.multi_dataset_files = multi_dataset_files(&plan.lines);
    write_csv(&at(b"labels.csv"), &plan.lines)?;
    let json = ExportJson {
        wmk_version: env!("CARGO_PKG_VERSION"),
        selectors: opts.selectors.iter().map(|s| s.to_string()).collect(),
        snapshots: plan.snapshots.iter().map(|s| s.to_string()).collect(),
        all_files: opts.all_files,
        files: built.files,
        bytes: built.bytes,
        label_lines: built.label_lines,
    };
    let mut text = serde_json::to_vec_pretty(&json)
        .map_err(|e| Error::Config(format!("cannot encode export.json: {e}")))?;
    text.push(b'\n');
    write_new(&at(b"export.json"), &text)?;

    for f in &folders {
        finish_dir(&at(f))?;
    }
    finish_dir(partial)?;
    Ok(built)
}

/// Write one file, its mode and mtime, and fsync it. `Ok(Some(reason))`
/// means the content could not be read back intact and the file was
/// removed; errors writing the destination are returned.
fn write_file(
    reader: &UnitReader,
    path: &Path,
    file: &PlannedFile,
    job: &Job,
) -> Result<Option<String>> {
    let units = match &job.units {
        Ok(u) => u,
        Err(reason) => return Ok(Some(reason.clone())),
    };
    let f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| Error::io(path, e))?;
    let mut w = BufWriter::with_capacity(1 << 20, f);
    let bad = match reader.write_content(units, &mut w) {
        Ok(got) if got == file.content => None,
        Ok(got) => Some(format!(
            "content hashes to {got}, catalog says {}",
            file.content
        )),
        // Write errors carry an empty path (see `write_content`).
        Err(Error::Io { path: p, source }) if p.as_os_str().is_empty() => {
            return Err(Error::io(path, source))
        }
        Err(e) => Some(e.to_string()),
    };
    if let Some(reason) = bad {
        drop(w);
        fs::remove_file(path).map_err(|e| Error::io(path, e))?;
        return Ok(Some(reason));
    }
    let f = w
        .into_inner()
        .map_err(|e| Error::io(path, e.into_error()))?;
    f.set_permissions(Permissions::from_mode(file.mode & 0o777))
        .map_err(|e| Error::io(path, e))?;
    filetime::set_file_handle_times(&f, None, Some(file_time(file.mtime_ns)))
        .map_err(|e| Error::io(path, e))?;
    f.sync_all().map_err(|e| Error::io(path, e))?;
    Ok(None)
}

/// Clear the unreadable contents' `file` in `lines`, then sort them again
/// by `(file, snapshot, original_path, scheme)`.
fn clear_unreadable(lines: &mut [LabelLine], unreadable: &[(Vec<u8>, String)]) {
    let gone: HashSet<&[u8]> = unreadable.iter().map(|(p, _)| p.as_slice()).collect();
    for l in lines.iter_mut() {
        if l.file.as_deref().is_some_and(|f| gone.contains(f)) {
            l.file = None;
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
}

/// Written files whose lines name more than one dataset. `lines` is sorted
/// by file, so each file's lines are together.
fn multi_dataset_files(lines: &[LabelLine]) -> u64 {
    let mut n = 0;
    let mut i = 0;
    while i < lines.len() {
        let file = &lines[i].file;
        let group = lines[i..].iter().take_while(|l| &l.file == file);
        let len = group.clone().count();
        if file.is_some() && group.clone().any(|l| l.dataset != lines[i].dataset) {
            n += 1;
        }
        i += len;
    }
    n
}

/// A path as text: as is when it is UTF-8, else in wmk's display escaping.
fn path_text(p: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(p) {
        Ok(s) => Cow::Borrowed(s),
        Err(_) => Cow::Owned(display_bytes(p)),
    }
}

/// Append `field` with RFC 4180 quoting: quoted when it holds `,`, `"`, CR
/// or LF, with each `"` doubled.
fn push_field(out: &mut String, field: &str) {
    if field.contains([',', '"', '\r', '\n']) {
        out.push('"');
        out.push_str(&field.replace('"', "\"\""));
        out.push('"');
    } else {
        out.push_str(field);
    }
}

/// `fields`, quoted and joined by `,`, ending in `\n`.
fn csv_row(fields: &[&str]) -> String {
    let mut row = String::new();
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            row.push(',');
        }
        push_field(&mut row, f);
    }
    row.push('\n');
    row
}

/// One `labels.csv` row.
fn label_row(l: &LabelLine) -> String {
    let file = l.file.as_deref().map(path_text).unwrap_or_default();
    csv_row(&[
        &file,
        &l.scheme,
        &l.value,
        &l.snapshot.to_string(),
        &l.dataset,
        &path_text(&l.original_path),
    ])
}

fn write_csv(path: &Path, lines: &[LabelLine]) -> Result<()> {
    let f = create(path, 0o644)?;
    let mut w = BufWriter::with_capacity(1 << 20, f);
    let io = |e| Error::io(path, e);
    w.write_all(CSV_HEADER.as_bytes()).map_err(io)?;
    w.write_all(b"\n").map_err(io)?;
    for l in lines {
        w.write_all(label_row(l).as_bytes()).map_err(io)?;
    }
    let f = w
        .into_inner()
        .map_err(|e| Error::io(path, e.into_error()))?;
    f.sync_all().map_err(io)
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut f = create(path, 0o644)?;
    f.write_all(bytes).map_err(|e| Error::io(path, e))?;
    f.sync_all().map_err(|e| Error::io(path, e))
}

fn create(path: &Path, mode: u32) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .map_err(|e| Error::io(path, e))
}

/// Open a finished folder up to `0o755` and fsync it.
fn finish_dir(path: &Path) -> Result<()> {
    fs::set_permissions(path, Permissions::from_mode(0o755)).map_err(|e| Error::io(path, e))?;
    fsync_dir(path)
}

/// `export.json`: enough to repeat the export.
#[derive(Serialize)]
struct ExportJson {
    wmk_version: &'static str,
    selectors: Vec<String>,
    snapshots: Vec<String>,
    all_files: bool,
    files: u64,
    bytes: u64,
    label_lines: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::Hash32;

    #[test]
    fn rfc4180_quoting() {
        assert_eq!(csv_row(&["a", "b c", ""]), "a,b c,\n");
        assert_eq!(
            csv_row(&["a,b", "q\"t", "x\ny", "x\ry"]),
            "\"a,b\",\"q\"\"t\",\"x\ny\",\"x\ry\"\n"
        );
    }

    #[test]
    fn a_name_clash_fails_instead_of_overwriting() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = Repo::init(&tmp.path().join("r")).unwrap();
        let partial = tmp.path().join("p");
        fs::create_dir(&partial).unwrap();
        // Two planned files under one name, as a folding gap would give.
        let file = PlannedFile {
            rel_path: b"cat/x.jpg".to_vec(),
            content: Hash32::of(b""),
            mode: 0o644,
            mtime_ns: 0,
        };
        let mut plan = ExportPlan {
            files: vec![file.clone(), file],
            ..ExportPlan::default()
        };
        let jobs = (0..2)
            .map(|i| Job {
                file: i,
                size: 0,
                units: Ok(Vec::new()),
            })
            .collect();
        let opts = ExportOptions {
            workers: 1,
            ..ExportOptions::default()
        };
        let err = build(&repo, &partial, &opts, &mut plan, jobs).unwrap_err();
        assert!(
            matches!(&err, Error::Io { source, .. }
                if source.kind() == std::io::ErrorKind::AlreadyExists),
            "{err}"
        );
    }

    #[test]
    fn partial_left_names_the_directory() {
        let err = Error::PartialLeft {
            partial: PathBuf::from("/x/out.wmk-partial-1"),
            source: Box::new(Error::Corrupt("boom".into())),
        };
        assert_eq!(
            err.to_string(),
            "repository is corrupt: boom; the unfinished output is left in /x/out.wmk-partial-1"
        );
    }

    #[test]
    fn non_utf8_paths_use_display_escaping() {
        assert_eq!(path_text(b"cat/a.jpg"), "cat/a.jpg");
        assert_eq!(path_text(b"cat/a\xff.jpg"), "cat/a\\xff.jpg");
    }

    #[test]
    fn folder_is_before_the_last_slash() {
        assert_eq!(folder(b"cat/a.jpg"), Some(&b"cat"[..]));
        assert_eq!(folder(b"a.jpg"), None);
    }
}
