use crate::cmd::open_repo;
use crate::output::{display_bytes, display_path, emit};
use crate::{Cli, ExportIncomplete};
use anyhow::Result;
use clap::Args;
use drmanhattan_core::catalog::Catalog;
use drmanhattan_core::export::{self, ExportOptions, ExportReport, Selector};
use serde::Serialize;
use std::fmt;
use std::path::PathBuf;

#[derive(Args)]
pub struct ExportArgs {
    /// Destination; must not exist (its parent must)
    pub dest: PathBuf,
    /// Label to export, as scheme=value (repeatable; the first one a file
    /// matches names its folder)
    #[arg(long = "label", value_name = "SCHEME=VALUE", required = true)]
    pub labels: Vec<String>,
    /// Snapshot in scope: `latest`, a full id, or an id prefix (repeatable;
    /// default: every complete and damaged snapshot)
    #[arg(long = "snapshot", value_name = "SNAPSHOT")]
    pub snapshots: Vec<String>,
    /// Export every format, not only images (OS trash is still left out)
    #[arg(long)]
    pub all_files: bool,
    /// Writer threads (0 = one per CPU)
    #[arg(long, default_value_t = 0)]
    pub workers: usize,
}

#[derive(Serialize)]
struct Unreadable {
    path: String,
    reason: String,
}

#[derive(Serialize)]
struct Report {
    dest: String,
    files: u64,
    bytes: u64,
    label_lines: u64,
    multi_dataset_files: u64,
    excluded_non_image: u64,
    excluded_trash: u64,
    unmatched: Vec<String>,
    /// Selected files left out because their content could not be read
    /// back intact.
    unreadable: Vec<Unreadable>,
    elapsed_ms: u64,
}

impl Report {
    fn new(dest: String, r: &ExportReport) -> Report {
        Report {
            dest,
            files: r.files,
            bytes: r.bytes,
            label_lines: r.label_lines,
            multi_dataset_files: r.multi_dataset_files,
            excluded_non_image: r.excluded_non_image,
            excluded_trash: r.excluded_trash,
            unmatched: r
                .unmatched
                .iter()
                .map(|s| display_bytes(s.to_string().as_bytes()))
                .collect(),
            unreadable: r
                .unreadable
                .iter()
                .map(|(p, reason)| Unreadable {
                    path: display_bytes(p),
                    reason: reason.clone(),
                })
                .collect(),
            elapsed_ms: r.elapsed_ms,
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "exported to {}", self.dest)?;
        write!(
            f,
            "{} files, {} bytes, {} label lines, {} ms",
            self.files, self.bytes, self.label_lines, self.elapsed_ms
        )?;
        if self.multi_dataset_files > 0 {
            write!(
                f,
                "\nfiles labelled by more than one dataset: {}",
                self.multi_dataset_files
            )?;
        }
        if self.excluded_non_image > 0 {
            write!(f, "\nleft out (not an image): {}", self.excluded_non_image)?;
        }
        if self.excluded_trash > 0 {
            write!(f, "\nleft out (OS trash): {}", self.excluded_trash)?;
        }
        for s in &self.unmatched {
            write!(f, "\nno file matches --label {s}")?;
        }
        for u in &self.unreadable {
            write!(f, "\nunreadable, not exported: {}: {}", u.path, u.reason)?;
        }
        Ok(())
    }
}

/// Returns exit code 0; when contents could not be read, prints the report
/// and fails with `ExportIncomplete` (exit code 2).
pub fn run(cli: &Cli, args: &ExportArgs) -> Result<i32> {
    let repo = open_repo(cli)?;
    let selectors = args
        .labels
        .iter()
        .map(|s| Selector::parse(s))
        .collect::<Result<Vec<_>, _>>()?;
    let snapshots = if args.snapshots.is_empty() {
        Vec::new()
    } else {
        let cat = Catalog::open_readonly(&repo.catalog_path())?;
        args.snapshots
            .iter()
            .map(|s| cat.resolve_snapshot(s))
            .collect::<Result<Vec<_>, _>>()?
    };
    let opts = ExportOptions {
        selectors,
        snapshots,
        all_files: args.all_files,
        workers: args.workers,
    };
    let r = export::run(&repo, &args.dest, &opts)?;
    emit(cli.json, &Report::new(display_path(&args.dest), &r))?;
    if !r.unreadable.is_empty() {
        return Err(ExportIncomplete(r.unreadable.len()).into());
    }
    Ok(0)
}
