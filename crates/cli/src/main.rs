mod cmd;
mod output;

use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "wmk",
    about = "wmk (watchmaker): disassemble directories into storage units and rebuild them exactly",
    version
)]
pub struct Cli {
    /// Repository path (or set WMK_REPO)
    #[arg(long, global = true, env = "WMK_REPO")]
    pub repo: Option<PathBuf>,
    /// Emit machine-readable JSON
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Create a new repository
    Init(cmd::init::InitArgs),
    /// Snapshot a directory into the repository
    Ingest(cmd::ingest::IngestArgs),
    /// Replace a snapshot's labels
    Label(cmd::label::LabelArgs),
    /// Compute the manifest hash of a live directory
    Manifest(cmd::manifest::ManifestArgs),
    /// Rebuild a snapshot byte-exact in a new directory
    Restore(cmd::restore::RestoreArgs),
    /// Write a new dataset from labelled files
    Export(cmd::export::ExportArgs),
    /// Rebuild the catalog from the pack files
    Recover(cmd::recover::RecoverArgs),
    /// Check that stored data is intact
    Verify(cmd::verify::VerifyArgs),
    /// Show path-level differences between a snapshot and a live directory
    Diff(cmd::diff::DiffArgs),
    /// List snapshots
    Ls(cmd::ls::LsArgs),
    /// Browse a snapshot's tree
    Show(cmd::show::ShowArgs),
    /// Repository totals and dedup ratios
    Stats(cmd::stats::StatsArgs),
    /// Look up an entry id: snapshot, path and content
    Resolve(cmd::resolve::ResolveArgs),
    /// Find every entry with a given content hash
    Find(cmd::find::FindArgs),
    /// Stream file bytes to stdout
    ///
    /// Bytes are verified against the content hash as they stream. A mismatch
    /// can only be detected after the bytes were written, and written bytes
    /// cannot be recalled: if the exit code is nonzero, discard the output.
    Cat(cmd::cat::CatArgs),
}

/// `verify` found problems (exit code 2).
#[derive(Debug)]
pub struct VerifyFailed(pub usize);

impl std::fmt::Display for VerifyFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "verification failed: {} problem(s)", self.0)
    }
}

impl std::error::Error for VerifyFailed {}

/// `diff` found differences other than expected-missing (exit code 2).
#[derive(Debug)]
pub struct DiffFound(pub usize);

impl std::fmt::Display for DiffFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} difference(s) found", self.0)
    }
}

impl std::error::Error for DiffFound {}

/// `export` skipped contents it could not read back intact (exit code 2).
#[derive(Debug)]
pub struct ExportIncomplete(pub usize);

impl std::fmt::Display for ExportIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "export incomplete: {} file(s) could not be read back intact",
            self.0
        )
    }
}

impl std::error::Error for ExportIncomplete {}

/// Map an error to a process exit code: 2 for verification failure,
/// differences found or an incomplete export, otherwise 1. (3, entries
/// withheld, is a success-path code.)
pub fn exit_code(err: &anyhow::Error) -> i32 {
    let damaged = matches!(
        err.downcast_ref::<drmanhattan_core::error::Error>(),
        Some(drmanhattan_core::error::Error::Damaged { .. })
    );
    if damaged || err.is::<VerifyFailed>() || err.is::<DiffFound>() || err.is::<ExportIncomplete>()
    {
        2
    } else {
        1
    }
}

fn main() {
    // Crash tests set failpoints through the FAILPOINTS environment variable.
    #[cfg(feature = "failpoints")]
    let _scenario = fail::FailScenario::setup();
    let cli = Cli::parse();
    let result = match &cli.command {
        Command::Init(args) => cmd::init::run(&cli, args).map(|()| 0),
        Command::Ingest(args) => cmd::ingest::run(&cli, args),
        Command::Label(args) => cmd::label::run(&cli, args).map(|()| 0),
        Command::Manifest(args) => cmd::manifest::run(&cli, args).map(|()| 0),
        Command::Restore(args) => cmd::restore::run(&cli, args),
        Command::Export(args) => cmd::export::run(&cli, args),
        Command::Recover(args) => cmd::recover::run(&cli, args),
        Command::Verify(args) => cmd::verify::run(&cli, args),
        Command::Diff(args) => cmd::diff::run(&cli, args),
        Command::Ls(args) => cmd::ls::run(&cli, args).map(|()| 0),
        Command::Show(args) => cmd::show::run(&cli, args).map(|()| 0),
        Command::Stats(args) => cmd::stats::run(&cli, args).map(|()| 0),
        Command::Resolve(args) => cmd::resolve::run(&cli, args).map(|()| 0),
        Command::Find(args) => cmd::find::run(&cli, args).map(|()| 0),
        Command::Cat(args) => cmd::cat::run(&cli, args).map(|()| 0),
    };
    match result {
        Ok(0) => {}
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(exit_code(&err));
        }
    }
}
