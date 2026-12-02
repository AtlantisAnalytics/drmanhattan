//! `wmk export`: build a new dataset from a label selection across
//! snapshots. [`plan`] decides what goes where; [`write`] carries the plan
//! out.

pub mod plan;
pub mod write;

pub use plan::{ExportOptions, Selector};
pub use write::ExportReport;

use crate::catalog::Catalog;
use crate::error::Result;
use crate::repo::Repo;
use std::path::Path;
use std::time::Instant;

/// Export the files selected by `opts` to `dest`, which must not exist (its
/// parent must). Nothing is created when the checks fail or nothing is
/// selected; a content that cannot be read back intact is skipped and
/// listed in the report's `unreadable`.
pub fn run(repo: &Repo, dest: &Path, opts: &ExportOptions) -> Result<ExportReport> {
    let started = Instant::now();
    let target = write::Target::check(dest)?;
    let cat = Catalog::open_readonly(&repo.catalog_path())?;
    let plan = plan::plan(&cat, opts)?;
    write::write(repo, &cat, &target, opts, plan, started)
}
