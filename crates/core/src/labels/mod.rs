pub mod pattern;
mod record;
mod relabel;
mod rows;

pub use pattern::{LabelPattern, PathMatch};
pub use record::LabelRecord;
#[cfg(feature = "test-seams")]
#[doc(hidden)]
pub use relabel::__write_record_for_test;
pub use relabel::{relabel, RelabelReport};
pub(crate) use rows::replace_labels_in;
pub use rows::{replace_labels, LabelStats};
