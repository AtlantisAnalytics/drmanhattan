# Labels and `wmk export` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Folder-pattern labels at ingest, `wmk label` relabelling that survives `recover`, and `wmk export`, which writes one copy of each selected image into a class folder plus `labels.csv` and `export.json`.

**Architecture:** A new `labels` module parses and matches patterns and writes `label` rows. A new unit kind, `label_record`, stores each relabel in its own small sealed pack. `recover` gains a labels step that picks each snapshot's latest record. A new `export` module plans the output (selection, folders, names) in one pass over the catalog. It then writes files in parallel through `UnitReader`, checking every content hash, inside a partial directory that is renamed into place at the end.

**Tech Stack:** Rust workspace (`crates/core`, `crates/cli`): rusqlite, ciborium, rayon, clap, unicode-normalization. `serde_json` moves from dev-dependency to dependency in core, for `export.json`.

**Spec:** `docs/superpowers/specs/2026-12-01-labels-and-export-design.md`. Background: v1 spec `docs/superpowers/specs/2026-10-24-wmk-v1-design.md` §6.1, §6.3 and §10, and the recover spec `docs/superpowers/specs/2026-11-25-recover-design.md`.

## Global Constraints

- Run cargo as `PATH="$HOME/.cargo/bin:$PATH" cargo ...`. Homebrew's older rustc otherwise shadows rustup's.
- Before every commit: `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, and `cargo clippy --all-targets -- -D warnings` must all pass. At the end: `cargo test --all-features --no-fail-fast`.
- The repository is public: no host names, user names or personal paths in code, tests, fixtures or commit messages.
- Packs are only appended to. Nothing rewrites or deletes a pack.
- Pattern rule (spec): a pattern matches the **directories** of a file entry's path relative to the snapshot root. The file name is never matched or captured. `{class}` matches files directly in a class folder, `{class}/**` matches files at any depth below one. Recover uses the same rule, so this rule is part of the format.
- Image formats exported by default: `jpeg`, `png`, `webp`, `gif`, `avif`, `heic`.
- OS trash, never exported, even with `--all-files`:
  - files named `.DS_Store`, `Thumbs.db`, `ehthumbs.db` or `desktop.ini`;
  - names starting with `._`;
  - anything under a path component `.Spotlight-V100`, `.Trashes`, `.fseventsd` or `__MACOSX`.
- `labels.csv` header, exactly: `file,scheme,value,snapshot,dataset,original_path`.
- Commit messages end with:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_014XuLEBgd3XjPqDATaEvquq
  ```
  Write each message to a file and use `git commit -F` (no heredocs).
- Format version 3 is only for repositories that hold labels. `wmk init` and unlabelled repositories stay at version 2.

## Rulings (plan decisions the spec leaves open or gets wrong)

1. **`label_seq` lives in a new table, not in a `snapshot` column.** The spec says "a new `snapshot.label_seq` column", but the snapshot record header carries every `snapshot` column (v1 spec §6.3). A new column would change the snapshot record format. Version 3 instead adds `label_record(snapshot_id BLOB PRIMARY KEY REFERENCES snapshot(id), seq INTEGER NOT NULL, unit_hash BLOB NOT NULL)`, which holds each snapshot's latest record.
2. **Ties on `seq` are broken by `written_at`, then by unit hash.** A crash after the pack write but before the catalog commit leaves a record the catalog never counted, so the next relabel reuses its `seq`. The later `written_at` is the newer relabel. Recover warns whenever it breaks a tie.
3. **The upgrade order is wmk.toml first, then the catalog.** `Repo::ensure_format_v3` writes `format_version = 3` before it adds the v3 table and `user_version = 3`. An older wmk then refuses the repository before any v3 data exists.
4. **Labels at ingest are written in their own transaction,** after the hard-link flush and before the snapshot record is written. If that crash window is hit, the snapshot is never marked complete, so no half-labelled snapshot can be complete.
5. **An export that selects nothing** fails before creating anything.
6. **Export memory** is proportional to the number of files exported (the planned names), not to the repository size.

## Review Focus

1. **Relabel crash between the pack write and the catalog commit.** The next relabel must still win on `recover` (Task 4 test `recover_prefers_later_written_at_on_seq_tie`).
2. **Default APFS: names differing only in case or Unicode form** (`IMG_1.JPG`/`img_1.jpg`, NFC/NFD `é`, folders `Cat`/`cat`). The export must never refuse and must give identical names on every filesystem (Task 5 test `export_names_clash_by_folded_form`).
3. **One image labelled `dog` in an earlier dataset and `cat` in a later one, exported with `--label class=cat --label class=dog`.** It goes in `cat/`, named after its `cat` entry (Task 5 test `export_folder_and_name_follow_first_matching_selector`).
4. **A class folder name that is not UTF-8.** Ingest reports it and records no label, and later files still get labelled (Task 2 test `non_utf8_class_is_reported_not_labelled`).
5. **Export into a destination that exists, or whose parent is missing.** It refuses before writing anything, and no partial directory is left (Task 6 test `export_refuses_existing_destination`).

---

### Task 1: Label patterns

**Files:**
- Create: `crates/core/src/labels/mod.rs` (`pub mod pattern;` plus the re-exports below)
- Create: `crates/core/src/labels/pattern.rs`
- Modify: `crates/core/src/lib.rs` (`pub mod labels;`)
- Test: unit tests in `pattern.rs`

**Interfaces:**
- Produces:
  - `pub struct LabelPattern`, which implements `Display` (prints the source text unchanged) and `Clone`, `Debug`, `PartialEq`, `Eq`;
  - `LabelPattern::parse(s: &str) -> Result<LabelPattern>`, failing with `Error::Config(msg)`;
  - `LabelPattern::match_path(&self, path: &[u8]) -> PathMatch`;
  - `pub enum PathMatch { NoMatch, Labels(Vec<(String, String)>), NotUtf8 { component: Vec<u8> } }`, where the labels are `(scheme, value)` in pattern order.

- [ ] **Step 1: Write failing tests** in `pattern.rs`:
  - `parse_rejects`: each of `""`, `"{}"`, `"{class}/{class}"`, `"**/{class}"`, `"{class}/**/x"`, `"{cl/ass}"`, `"a{b}c"` is an `Err`.
  - `matches_directories_only`:
    - `{class}/**` on `cat/0001.jpg` gives `Labels([("class","cat")])`;
    - on `cat/sub/2.jpg` it gives the same;
    - on `README.txt` it gives `NoMatch`.
  - `exact_depth_without_globstar`: `{class}` on `cat/1.jpg` gives `Labels([("class","cat")])`, and on `cat/sub/1.jpg` gives `NoMatch`.
  - `split_and_class`: `{split}/{class}/**` on `train/cat/0001.jpg` gives `[("split","train"),("class","cat")]`.
  - `star_skips_one`: `*/{class}/**` on `a/cat/x.jpg` gives `[("class","cat")]`, and on `cat/x.jpg` gives `NoMatch`.
  - `non_utf8_capture`: `{class}/**` on `b"\xff/x.jpg"` gives `NotUtf8 { component: b"\xff".to_vec() }`.
  - `display_roundtrips`: `LabelPattern::parse(p).to_string() == p`.
- [ ] **Step 2: Run** `cargo test -p drmanhattan-core labels::pattern`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement.**
  - Grammar: components separated by `/`. Each component is one of:
    - `{name}`, where `name` is `[A-Za-z_][A-Za-z0-9_]*` and unique within the pattern;
    - `*`;
    - `**`, last component only;
    - a literal with no `{`, `}` or `*`, which matches its exact bytes. This is a spec §10 extension, allowed because the grammar is otherwise silent.
  - Matching: split the path on `/`, drop the last component (the file name), and match the remaining directory components.
- [ ] **Step 4: Run** the tests again. Expected: PASS.
- [ ] **Step 5: Commit** `feat(labels): parse and match folder label patterns`.

### Task 2: Format version 3, label rows, and `ingest --labels`

**Files:**
- Modify: `crates/core/src/catalog/schema.rs`:
  - `SUPPORTED_VERSIONS = [1, 2, 3]`;
  - `pub const V3_SQL` creates the `label_record` table (Ruling 1) and sets `PRAGMA user_version = 3`;
  - `SCHEMA_SQL` still creates version 2.
- Modify: `crates/core/src/catalog/mod.rs`. Add `Catalog::upgrade_to_v3(&self) -> Result<()>`. It is idempotent and runs `V3_SQL` in `BEGIN IMMEDIATE` only when `user_version < 3`.
- Modify: `crates/core/src/config.rs`. Accept `format_version` 1, 2 or 3.
- Modify: `crates/core/src/repo.rs`. Add `Repo::ensure_format_v3(&self, cat: &Catalog) -> Result<()>` (Ruling 3). It writes wmk.toml from a copy of `self.config`, because ingest and relabel only borrow the repo. Nothing reads the in-memory version after open.
- Create: `crates/core/src/labels/rows.rs`.
- Modify: `crates/core/src/ingest/mod.rs`. Add `IngestOptions.labels: Option<LabelPattern>`. Set the initial snapshot row's `label_pattern`. Call `replace_labels` before `write_record` (Ruling 4). Extend `IngestReport` with `labelled_files: u64` and `label_not_utf8: Vec<Vec<u8>>`.
- Modify: `crates/cli/src/cmd/ingest.rs`. Add `--labels <PATTERN>`, parsed with `LabelPattern::parse` before the ingest starts. Show the two new report fields in both text and JSON output.
- Test: `crates/core/tests/labels.rs` (new), `crates/cli/tests/cli.rs`.

**Interfaces:**
- Consumes: `LabelPattern`, `PathMatch` (Task 1).
- Produces:
  - `labels::replace_labels(cat: &Catalog, snapshot: Id, pattern: Option<&LabelPattern>) -> Result<LabelStats>`, which in one transaction:
    - deletes the snapshot's `label` rows;
    - sets `snapshot.label_pattern`;
    - streams the file entries and inserts a row per capture;
  - `pub struct LabelStats { pub labelled_files: u64, pub not_utf8: Vec<Vec<u8>> }`, where `not_utf8` holds entry paths sorted bytewise;
  - `Catalog::upgrade_to_v3`, `Repo::ensure_format_v3`.

- [ ] **Step 1: Write failing tests** in `crates/core/tests/labels.rs`. Use a temp tree with `cat/a.jpg`, `cat/sub/b.jpg`, `dog/c.jpg` and `README.txt`, plus the helpers already in `tests/common/`.
  - `ingest_with_labels_writes_rows`:
    - ingest with `{class}/**`;
    - `SELECT e.path, l.scheme, l.value FROM label l JOIN entry e ON e.id = l.entry_id` returns exactly the three images with `class` set to `cat`, `cat` and `dog`;
    - `README.txt` has no row;
    - the report has `labelled_files == 3`;
    - `snapshot.label_pattern == "{class}/**"`.
  - `labelled_ingest_moves_repo_to_v3`: after the labelled ingest, `wmk.toml` `format_version == 3` and `PRAGMA user_version == 3`.
  - `unlabelled_ingest_stays_v2`: both versions are still 2.
  - `non_utf8_class_is_reported_not_labelled`:
    - a directory named `b"\xff"` containing `x.jpg`, ingested with `{class}/**`;
    - `label_not_utf8 == [b"\xff/x.jpg"]`;
    - that file has no `label` row, and `cat/a.jpg` still has one.
  - `labels_are_not_in_manifest`: the same tree ingested with and without `--labels` gives equal `manifest_hash`.
  - CLI (`crates/cli/tests/cli.rs`):
    - `ingest_labels_flag`: `wmk ingest <dir> --labels '{class}/**' --json` exits 0 and its JSON has `"labelled_files": 3`;
    - `ingest_rejects_bad_pattern`: `--labels '**/{x}'` exits 1 and nothing is ingested (`wmk ls --json` is empty).
- [ ] **Step 2: Run** `cargo test --all-features -p drmanhattan-core --test labels` and `-p drmanhattan --test cli ingest_`. Expected: FAIL to compile (no `labels` field).
- [ ] **Step 3: Implement** the files above.
- [ ] **Step 4: Run** the Step 2 commands. Expected: PASS. Then run the full `cargo test --all-features --no-fail-fast`. Expected: PASS, with the recover and crash tests unchanged.
- [ ] **Step 5: Commit** `feat(labels): label files at ingest from a folder pattern (format v3)`.

### Task 3: Label records and `wmk label`

**Files:**
- Modify: `crates/core/src/pack.rs`. Add `UnitKind::LabelRecord = 3` (`"label_record"`) to `as_str`, `parse` and `from_u8`.
- Create: `crates/core/src/labels/record.rs`: CBOR encode and decode of `LabelRecord`, with the same strict rules as `RecordIndex` in `ingest/record.rs`. Unknown or missing fields are `Error::Corrupt`. Make the existing helpers `pub(crate)` where needed rather than copying them.
- Create: `crates/core/src/labels/relabel.rs`.
- Create: `crates/cli/src/cmd/label.rs`, and register `Label` in `main.rs` with the doc line "Replace a snapshot's labels".
- Test: `crates/core/tests/labels.rs`, `crates/cli/tests/cli.rs`.

**Interfaces:**
- Consumes: `replace_labels`, `ensure_format_v3` (Task 2).
- Produces:
  - `pub struct LabelRecord { pub snapshot_id: Id, pub seq: i64, pub label_pattern: Option<String>, pub written_at: i64 }`, with `LabelRecord::encode(&self) -> Result<Vec<u8>>` and `LabelRecord::decode(&[u8]) -> Result<LabelRecord>`.
  - `labels::relabel(repo: &Repo, snapshot: Id, pattern: Option<&LabelPattern>) -> Result<RelabelReport>`. In order:
    1. take the writer lock;
    2. `ensure_format_v3`;
    3. compute `seq` as the `label_record.seq` for the snapshot plus 1, or 1 if there is none;
    4. create a new pack holding the one record, via `PackWriter::create`, `append` and `seal` (the pack is fsynced);
    5. in one transaction, upsert the `pack` row, insert the `unit` row, upsert the `label_record` row, and run the `replace_labels` work.
  - `pub struct RelabelReport { pub seq: i64, pub unit: Hash32, pub labelled_files: u64, pub not_utf8: Vec<Vec<u8>> }`.
  - The CLI is `wmk label <snapshot> (--pattern <P> | --clear) [--json]`. It resolves the snapshot with `Catalog::resolve_snapshot`, and clap makes `--pattern` and `--clear` mutually exclusive, with one of them required.

- [ ] **Step 1: Write failing tests.**
  - `label_record_roundtrip`: `decode(encode(r)) == r`, including `label_pattern: None`. Decoding a map with an extra field is `Err`.
  - `relabel_replaces_rows`:
    - ingest with `{class}/**`, then relabel with `{a}/**`;
    - every `label` row now has scheme `a`;
    - `snapshot.label_pattern == "{a}/**"`;
    - `report.seq == 1`, and a second relabel gives `seq == 2`.
  - `relabel_clear`: `--clear` leaves 0 `label` rows and a null `label_pattern`.
  - `relabel_writes_a_label_record_unit`: the `unit` row of `report.unit` has kind `label_record`, and `verify` (full) reports 0 problems.
  - `relabel_upgrades_v2_repo`: relabelling an unlabelled v2 repository moves it to v3.
  - CLI `label_command`:
    - `wmk label latest --pattern '{class}/**' --json` exits 0 and prints `"seq": 1`;
    - `wmk label latest` with neither flag exits 2, which is clap's usage error.
- [ ] **Step 2: Run** `cargo test --all-features -p drmanhattan-core --test labels relabel` and `label_record`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the Step 2 commands, then the full suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(labels): wmk label, stored as a label record unit`.

### Task 4: Recover applies labels

**Files:**
- Modify: `crates/core/src/recover/mod.rs`. Add a `labels` step after `replay` and before `media`, recorded in `steps_ms.labels`. Set `format_version` to 3 when the rebuilt catalog holds any label pattern or label record, otherwise to 2.
- Modify: `crates/cli/src/cmd/recover.rs` only if it lists step names explicitly.
- Test: `crates/core/tests/recover.rs`.

**Interfaces:**
- Consumes: `LabelRecord::decode` (Task 3), `replace_labels` and `upgrade_to_v3` (Task 2).
- Produces:
  - `RecoverSteps.labels_ms: u64`, a new field;
  - recover warnings with these texts:
    - `label record {unit}: snapshot {id} was not recovered`;
    - `label records {a} and {b} for snapshot {id} share seq {n}; the later one is used`.

The step:
1. Read every `unit` row of kind `label_record` and decode it. A record that fails to decode is a warning naming the unit.
2. For each recovered snapshot, pick the record with the highest `(seq, written_at, unit_hash)` (Ruling 2). A tie on `seq` produces the tie warning.
3. Upsert the winner's `label_record` row.
4. Call `replace_labels` with the winner's pattern, or with the snapshot row's own `label_pattern` when there is no record.
5. If any pattern or record exists, call `upgrade_to_v3` on the new catalog before step 3.

- [ ] **Step 1: Write failing tests** in `tests/recover.rs`.
  - `recover_keeps_ingest_labels`: a labelled ingest, then recover. The rebuilt `label` rows, ordered by `(entry_id, scheme)`, equal the original's, and `wmk.toml` is still at version 3.
  - `recover_keeps_relabel`: ingest with `{class}/**`, relabel with `{a}/**`, then recover. The rows equal the post-relabel rows, and `label_record.seq == 1`.
  - `recover_prefers_later_written_at_on_seq_tie`:
    - Use a test seam `labels::__write_record_for_test(repo, LabelRecord)`, behind `test-seams`. It writes a record pack without touching the catalog.
    - Write seq 1 with pattern `{x}/**` and written_at 100, then seq 1 with `{a}/**` and written_at 200.
    - After recover the labels use scheme `a`, and the warnings contain `share seq 1`.
  - `recover_warns_on_orphan_label_record`: a record whose `snapshot_id` is random gives the warning `was not recovered` and exit 0.
  - `recover_unlabelled_repo_stays_v2`: `format_version == 2` afterwards.
- [ ] **Step 2: Run** `cargo test --all-features -p drmanhattan-core --test recover label`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the Step 2 command, then the full suite. Expected: PASS. `rebuilt_catalog_matches_original` must still pass unchanged.
- [ ] **Step 5: Commit** `feat(recover): rebuild labels from patterns and label records`.

### Task 5: Export planning (selection, folders, names, label rows)

**Files:**
- Create: `crates/core/src/export/mod.rs` (`pub mod plan;`, and later `write`)
- Create: `crates/core/src/export/plan.rs`
- Modify: `crates/core/src/lib.rs` (`pub mod export;`)
- Test: `crates/core/tests/export.rs` (new)

**Interfaces:**
- Consumes: the `label` rows (Tasks 2 to 4).
- Produces:
  - `pub struct Selector { pub scheme: String, pub value: String }`, with `Selector::parse("class=cat") -> Result<Selector>`. Parsing splits on the first `=`, and both sides must be non-empty.
  - `pub struct ExportOptions { pub selectors: Vec<Selector>, pub snapshots: Vec<Id>, pub all_files: bool, pub workers: usize }`, where `snapshots` empty means every `complete` and `damaged` snapshot.
  - `pub struct PlannedFile { pub rel_path: Vec<u8>, pub content: Hash32, pub mode: u32, pub mtime_ns: i64 }`.
  - `pub struct LabelLine { pub file: Option<Vec<u8>>, pub scheme: String, pub value: String, pub snapshot: Id, pub dataset: String, pub original_path: Vec<u8> }`.
  - `pub struct ExportPlan { pub files: Vec<PlannedFile>, pub lines: Vec<LabelLine>, pub excluded_non_image: u64, pub excluded_trash: u64, pub unmatched: Vec<Selector> }`.
  - `export::plan::plan(cat: &Catalog, opts: &ExportOptions) -> Result<ExportPlan>`. It returns `Error::Config("nothing to export: no file matches the selectors")` when `files` is empty (Ruling 5).

The rules, from the spec and its design calls:
- **Selection:** take file entries in scope that have any selector's `(scheme, value)`, and drop trash first. Without `all_files`, keep only contents whose `format` is in the image list.
- **Grouping:** group by content. A content's selector is the first selector, in command-line order, that any of its entries matches.
- **Folder and name:** the folder is that selector's value. The name is the file name of the content's first entry matching that selector, ordered by `(snapshot.started_at, path)`. That entry also supplies `mode` and `mtime_ns`.
- **Folding:** compare names by `fold(name) = NFC(lowercase(utf8_lossy(name)))`.
  - A folder whose folded value was already taken by a different value gets the suffix `-` followed by the first 8 hex digits of `BLAKE3(value)`.
  - A file whose folded `folder/name` was already taken gets the prefix of the first 8 hex digits of its content hash plus `-`.
  - Contents are assigned in `(folder, first entry's started_at, path)` order, so the result is deterministic.
- **Label lines:** add every `label` row of every in-scope entry whose content is planned, or was selected but cannot be read (the `file: None` case is filled in Task 6).
  - `dataset` is the snapshot's `note` if set, otherwise `display_path(source_root)`.
  - Sort the lines by `(file, snapshot, original_path, scheme)`.
- **Excluded files** are counted and get no lines.

- [ ] **Step 1: Write failing tests** in `tests/export.rs`, planning against ingested temp trees.
  - `export_one_copy_per_content`: two snapshots that both hold the same image at `cat/x.jpg` give 1 planned file, `cat/x.jpg`, and 2 label lines for it.
  - `export_folder_and_name_follow_first_matching_selector`:
    - snapshot A has `dog/a.jpg` and snapshot B has `cat/b.jpg`, with identical bytes;
    - the selectors are `class=cat` then `class=dog`;
    - the result is 1 file at `cat/b.jpg`, plus lines for both labels.
  - `export_names_clash_by_folded_form`:
    - `IMG_1.JPG` and `img_1.jpg` (different bytes) in `cat/` give `cat/IMG_1.JPG` and `cat/<8hex>-img_1.jpg`;
    - a value `Cat` next to `cat` gives folder `Cat-<8hex of BLAKE3("Cat")>` for whichever comes second in the deterministic order;
    - NFC `é.jpg` and NFD `é.jpg` clash in the same way.
  - `export_images_only_by_default`:
    - `cat/notes.txt`, `cat/.DS_Store` and `cat/x.jpg` (a real JPEG header) give only `cat/x.jpg`, with `excluded_non_image == 1` and `excluded_trash == 1`;
    - with `all_files`, the plan gains `cat/notes.txt` and `excluded_trash` is still 1;
    - `__MACOSX/cat/x.jpg` is trash.
  - `export_unmatched_selector_reported`: `class=zebra` next to `class=cat` gives `unmatched == [zebra]`.
  - `export_nothing_selected_fails`: only `class=zebra` gives an `Err` containing `nothing to export`.
  - `export_lines_sorted_and_dataset_named`: ingest with `note = "set-A"`. Every line's `dataset == "set-A"`, and the lines are in the stated order.
- [ ] **Step 2: Run** `cargo test --all-features -p drmanhattan-core --test export`. Expected: FAIL.
- [ ] **Step 3: Implement** `plan.rs`. Use SQL joins over `label`, `entry`, `snapshot` and `content`, with `entry_content_hash` and `label_scheme_value` doing the heavy lifting. Hold only the planned files and lines in memory (Ruling 6).
- [ ] **Step 4: Run** the Step 2 command. Expected: PASS.
- [ ] **Step 5: Commit** `feat(export): plan selection, folders and names`.

### Task 6: Export writing, `wmk export`, and README

**Files:**
- Create: `crates/core/src/export/write.rs`
- Modify: `crates/core/src/export/mod.rs`. Add `pub fn run(repo: &Repo, dest: &Path, opts: &ExportOptions) -> Result<ExportReport>`.
- Modify: `crates/core/Cargo.toml`. Move `serde_json` to `[dependencies]`.
- Create: `crates/cli/src/cmd/export.rs`, and register `Export` in `main.rs` with the doc line "Write a new dataset from labelled files". Exit 2 through a new `ExportIncomplete(usize)` error, like `VerifyFailed`.
- Modify: `README.md`. Document labelling at ingest, `wmk label`, `wmk export`, and two SQL examples: "all files labelled class=X" and "every label of a content".
- Test: `crates/core/tests/export.rs`, `crates/cli/tests/cli.rs`.

**Interfaces:**
- Consumes: `plan` and the types from Task 5, plus `UnitReader::write_content` and `Catalog::content_units`.
- Produces: `pub struct ExportReport { pub files: u64, pub bytes: u64, pub label_lines: u64, pub multi_dataset_files: u64, pub excluded_non_image: u64, pub excluded_trash: u64, pub unmatched: Vec<Selector>, pub unreadable: Vec<(Vec<u8>, String)>, pub elapsed_ms: u64 }`. `unreadable` holds `(planned path, reason)`.

Writing:
1. **Checks before writing:**
   - `dest` must not exist (`Error::Config("destination exists: …")`);
   - its parent must exist and be a directory;
   - free space must be at least the planned bytes.
2. Build everything in `<dest>.wmk-partial-<Id::new_v7()>`, creating folders at `0o700`.
3. Write the files on `workers` rayon threads (0 means one per CPU). Each file goes through `UnitReader::write_content`, and the returned hash must equal `content`.
   - A content with a missing unit or a hash mismatch: delete that file, add it to `unreadable`, and set its lines' `file` to `None`. The CSV writes `None` as an empty field.
4. **`labels.csv`:**
   - Quoting: RFC 4180. Quote a field containing `,`, `"`, CR or LF, and double any quotes inside it.
   - Non-UTF-8 paths use `display_path`'s escaping.
5. **`export.json`** (serde_json, pretty) holds:
   - `wmk_version` (`env!("CARGO_PKG_VERSION")`);
   - `selectors`, as `"scheme=value"` strings;
   - `snapshots`, as ids;
   - `all_files`;
   - `files`, `bytes` and `label_lines`.
6. Set each file's mode to `planned.mode & 0o777` and its mtime, then set the folders to `0o755`. fsync, then rename the partial directory to `dest`.
7. Any error before the rename leaves the partial directory in place, and the error message names it.

- [ ] **Step 1: Write failing tests.**
  - `export_writes_tree_csv_and_json`:
    - two labelled snapshots that overlap, exported with `class=cat`;
    - the files under `dest` are byte-identical to their sources;
    - `labels.csv`'s first line is exactly `file,scheme,value,snapshot,dataset,original_path`, followed by one line per label;
    - `export.json` parses and holds the selectors;
    - no `*.wmk-partial-*` entry is left beside `dest`.
  - `export_refuses_existing_destination`: an existing `dest` gives an `Err` containing `destination exists`, nothing new appears in the parent directory, and a missing parent gives an `Err` as well.
  - `export_skips_unreadable_and_reports`:
    - corrupt one unit of an exported image, using the same pack-byte flip helper `tests/recover.rs` uses;
    - that image is missing from `dest`, and `report.unreadable.len() == 1`;
    - its `labels.csv` lines have an empty `file`;
    - the other files are present.
  - `export_csv_quotes_commas`: a class folder named `a,b` produces a CSV field `"a,b"`.
  - `export_deterministic`: two exports of the same selection give byte-identical `labels.csv` files.
  - CLI:
    - `export_command`: `wmk export <dest> --label class=cat --json` exits 0, and its JSON has `"files"`;
    - `export_exit_2_on_unreadable`: the corrupt case exits 2.
- [ ] **Step 2: Run** `cargo test --all-features -p drmanhattan-core --test export` and `-p drmanhattan --test cli export_`. Expected: FAIL.
- [ ] **Step 3: Implement**, including the README section.
- [ ] **Step 4: Run** the full CI set: fmt, both clippy runs, `cargo test --all-features --no-fail-fast`, and the release proptest. Expected: all pass.
- [ ] **Step 5: Commit** `feat(export): wmk export writes class folders, labels.csv and export.json`.
