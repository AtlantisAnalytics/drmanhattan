//! The label record (format version 3): a CBOR map written into its own pack
//! each time a snapshot's labels are replaced. `recover` rebuilds the
//! snapshot's labels from the record with the highest `seq`.
//!
//! Decoding is strict, like the snapshot record's: unknown fields and
//! missing required fields are corruption. `label_pattern` is always
//! written, null when the labels were cleared.

use crate::error::{Error, Result};
use crate::ids::Id;
use crate::ingest::record::{to_cbor, B16};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// One replacement of a snapshot's labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelRecord {
    pub snapshot_id: Id,
    /// 1 for the first relabel of the snapshot, then 2, 3 and so on.
    pub seq: i64,
    /// The pattern in its canonical text form; `None` clears the labels.
    pub label_pattern: Option<String>,
    /// Wall-clock nanoseconds since the Unix epoch.
    pub written_at: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    snapshot_id: B16,
    seq: i64,
    label_pattern: Option<String>,
    written_at: i64,
}

fn corrupt(why: impl std::fmt::Display) -> Error {
    Error::Corrupt(format!("label record: {why}"))
}

impl LabelRecord {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let wire = Wire {
            snapshot_id: B16(self.snapshot_id),
            seq: self.seq,
            label_pattern: self.label_pattern.clone(),
            written_at: self.written_at,
        };
        let mut out = Vec::new();
        to_cbor(&wire, &mut out, Path::new("label record"))?;
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<LabelRecord> {
        let mut r = bytes;
        let wire: Wire = ciborium::from_reader(&mut r).map_err(|e| match e {
            ciborium::de::Error::Io(e) => corrupt(format!("read failed: {e}")),
            ciborium::de::Error::Syntax(at) => corrupt(format!("invalid CBOR at offset {at}")),
            ciborium::de::Error::Semantic(_, m) => corrupt(m),
            ciborium::de::Error::RecursionLimitExceeded => corrupt("nesting too deep"),
        })?;
        if !r.is_empty() {
            return Err(corrupt("trailing bytes"));
        }
        Ok(LabelRecord {
            snapshot_id: wire.snapshot_id.0,
            seq: wire.seq,
            label_pattern: wire.label_pattern,
            written_at: wire.written_at,
        })
    }
}
