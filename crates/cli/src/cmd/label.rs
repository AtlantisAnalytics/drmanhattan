use crate::cmd::open_repo;
use crate::output::{display_bytes, emit};
use crate::Cli;
use anyhow::{Context, Result};
use clap::Args;
use drmanhattan_core::catalog::Catalog;
use drmanhattan_core::labels::{self, LabelPattern};
use serde::Serialize;
use std::fmt;

#[derive(Args)]
pub struct LabelArgs {
    /// Snapshot to relabel: `latest`, a full id, or an id prefix
    pub snapshot: String,
    /// Folder pattern, e.g. `{class}/**`
    #[arg(long, conflicts_with = "clear", required_unless_present = "clear")]
    pub pattern: Option<String>,
    /// Remove the snapshot's labels
    #[arg(long)]
    pub clear: bool,
}

#[derive(Serialize)]
struct Report {
    snapshot: String,
    seq: i64,
    pattern: Option<String>,
    unit: String,
    labelled_files: u64,
    not_utf8: Vec<String>,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.pattern {
            Some(p) => write!(f, "labelled snapshot {} with {p}", self.snapshot)?,
            None => write!(f, "cleared the labels of snapshot {}", self.snapshot)?,
        }
        write!(
            f,
            "\nlabel record {} (unit {})\nlabelled files: {}",
            self.seq, self.unit, self.labelled_files
        )?;
        for p in &self.not_utf8 {
            write!(f, "\nnot labelled (directory name is not UTF-8): {p}")?;
        }
        Ok(())
    }
}

pub fn run(cli: &Cli, args: &LabelArgs) -> Result<()> {
    let repo = open_repo(cli)?;
    let pattern = args
        .pattern
        .as_deref()
        .map(LabelPattern::parse)
        .transpose()
        .context("invalid label pattern")?;
    let snapshot =
        Catalog::open_readonly(&repo.catalog_path())?.resolve_snapshot(&args.snapshot)?;
    let r = labels::relabel(&repo, snapshot, pattern.as_ref())?;
    emit(
        cli.json,
        &Report {
            snapshot: snapshot.to_string(),
            seq: r.seq,
            pattern: pattern.map(|p| p.to_string()),
            unit: r.unit.to_hex(),
            labelled_files: r.labelled_files,
            not_utf8: r.not_utf8.iter().map(|p| display_bytes(p)).collect(),
        },
    )
}
