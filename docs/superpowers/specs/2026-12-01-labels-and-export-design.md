# Labels and `wmk export`: design

Status: approved 2026-12-01.

## Why

The owner builds image datasets for specific purposes, labelling classes
by folder name (`cat/0001.jpg`). Over time these datasets pile up in plain
folders on different machines and drives, hundreds of gigabytes to a few
terabytes each, and they overlap: the same image appears in several of
them, sometimes labelled by different people for different purposes.

The owner wants to take these datasets apart and bring them back together:
get every raw image into one place, keep every label any dataset gave it,
and build new datasets by class from the combined pool. There is too much
data to sort by hand. One image may end up with several classes (`cat`
from one dataset, `outdoor` from another).

Getting the data into one place needs no new code: each folder is ingested
into one repository, over the network where needed (decided 2026-12-01;
ingest already removes the overlap, and on 10GbE wmk, not the network, is
the limit). What is missing is labels, which v1 designed (spec §10) but
never built, and a way to build a new dataset from them.

## Goals

1. **Labels from folder names.** `wmk ingest <dir> --labels <pattern>`
   records labels for every file whose path matches the pattern, as spec
   §10 describes (`{name}` captures a component, `*` skips one, `**` ends
   the pattern). Each captured name is a label scheme, its component the
   value: `{class}/**` on `cat/0001.jpg` gives `class = cat`.
2. **Relabelling.** `wmk label <snapshot> --pattern <pattern>` replaces a
   stored snapshot's labels, for example on datasets ingested before
   labels existed.
3. **Labels survive `recover`.** The pattern in effect for every snapshot
   is stored in the packs, so a rebuilt catalog has exactly the labels the
   old one had, including after a relabel.
4. **`wmk export`** writes a new dataset from a label selection across
   snapshots: one copy of each selected image in a class folder, plus a
   `labels.csv` listing every label every dataset gave it.
5. **Labels are queryable** from SQL and Python through the existing
   `label` table (spec §6.1, §12), unchanged.

## Non-goals

- **Train/validation/test splits.** Out of scope for wmk (owner,
  2026-12-01). Splits, and split leakage between overlapping datasets,
  belong to a separate, training-centric package to be designed later.
  A pattern may still capture a split folder as an ordinary label.
- Labels from sidecar files (CSV, JSON, COCO) or annotation tools.
- Mapping class names across labellers (`cat` vs `cats`). Names are
  kept exactly as written; a mapping can come later if needed.
- Labelling individual files by hand; labels come from patterns only.
- Near-duplicate detection (resized or recompressed copies). Exact copies
  are already one content.
- Other export layouts (an image in every matching folder, hard links).
  The owner chose one copy plus a sidecar to start, and will revisit after
  using it.
- Repository combining (dropped 2026-12-01; see Why).

## Anti-goals

- An export that silently leaves out a selected image or drops a label.
  Everything selected is written, or the export fails and says why.
- A relabel that a later `recover` silently undoes.
- An export containing bytes that were not checked against their hash.
- Overwriting or merging into an existing destination.

## Approaches considered

1. **`wmk export` in Rust (chosen by the owner).** Reuses restore's unit
   reader and verification, runs in parallel, one command for millions of
   files. Changing the sidecar means a new wmk build, which is a small
   edit.
2. **A Python script** over the read-only catalog, fetching each file with
   `wmk cat`. Easy to reshape while experimenting, but one process per
   file makes a 500,000-image export mostly process start-up, and it
   checks less than restore does. Rejected.
3. **No `label` table; derive labels from paths at query time.** Rejected:
   every consumer would re-implement pattern matching, and spec §12
   already promises queryable labels.

## Design

### Labels

- **Pattern grammar and matching:** spec §10's grammar. A pattern
  matches the *directories* of a file entry's path relative to the
  snapshot root, component by component; the file name itself is never
  matched or captured *(design call: otherwise `{class}/**` would label a
  root-level `README.txt` as `class=README.txt`)*. `{class}` matches files
  directly inside a class folder, `{class}/**` files at any depth below
  one, and `{split}/{class}/**` gives `train/cat/0001.jpg` split=train,
  class=cat. Recover recomputes labels with this same rule, so it is part
  of the format and must not change later.
  Directories, symlinks and non-matching files get no labels. A captured
  component that is not valid UTF-8 is reported and not labelled. A
  pattern that does not parse, repeats a capture name, or puts `**`
  anywhere but the end is rejected before any work starts.
- **Catalog:** one `label` row per (entry, scheme), as spec §6.1 already
  defines. `snapshot.label_pattern` holds the pattern in effect.
- **Ingest:** `--labels <pattern>` stores the pattern in the snapshot row
  (and so in the snapshot record header) and writes the label rows in the
  same transaction as the entries. Ingest's report counts labelled files
  and lists unlabelled UTF-8 failures.
- **`wmk label <snapshot> --pattern <pattern>`** takes the writer lock,
  writes a label record (below), then in one transaction replaces the
  snapshot's label rows and its `label_pattern`. `--clear` removes a
  snapshot's labels (a label record with a null pattern). `--json` as
  usual. Snapshots are named as elsewhere (id, unique prefix, `latest`).

### Label record (format version 3)

A relabel changes only the catalog today, and `recover` replays the
snapshot record's original pattern, so the relabel would be lost. A new
unit kind fixes this:

- `UnitKind::LabelRecord` (`label_record`, kind value 3): a CBOR map
  `{snapshot_id: id, seq: i64, label_pattern: text?, written_at: i64}`,
  decoded with the snapshot record's strict rules. `seq` counts a
  snapshot's relabels from 1; the catalog keeps the latest in a new
  `snapshot.label_seq` column (null before any relabel), and `wmk label`
  writes `label_seq + 1`. *(Design call: ordering by `seq`, not by
  `written_at`, so a machine with a slow clock cannot make `recover`
  bring back an older relabel. `written_at` is informational.)*
- `wmk label` writes it to a pack and fsyncs before touching the catalog,
  so a crash leaves either the old labels or a record that `recover` will
  apply.
- `recover` collects label records during the scan. For each snapshot it
  brings back, the pattern is the one in the label record with the
  highest `seq` (two records with the same `seq` cannot both come from
  `wmk label` under the writer lock; if found, the one with the larger
  unit hash wins and a warning names both), or the snapshot record's own
  pattern when there is none. It sets `label_seq` and computes label rows
  from that pattern. Label records naming snapshots that were not brought
  back are reported as warnings.
- **Format version 3** (wmk.toml `format_version` and catalog
  `user_version`): a repository moves to version 3 the first time it
  holds labels, either a labelled ingest or a first `wmk label`.
  *(Design call: an older wmk must refuse such a repository. A 0.3.x
  `recover` would otherwise rebuild a catalog with patterns but no label
  rows, and 0.4.0 would trust it.)* Repositories without labels stay at
  version 2 and remain readable by 0.3.x. The upgrade adds the
  `label_seq` column. `verify` accepts the new unit kind.

### `wmk export`

```
wmk export <dest> --label class=cat [--label class=dog ...]
                  [--snapshot <snap> ...] [--workers N] [--json]
```

- **Scope:** all complete and damaged snapshots, or those named with
  `--snapshot`. *(Design call, following the owner's recover choice of
  bringing back everything that checks out:)* a selected content that
  cannot be read back intact is skipped, named in the report, and its
  label rows still appear in `labels.csv` with an empty `file`; the
  export then finishes and exits 2, as restore does for damaged
  snapshots.
- **Selection:** every file entry in scope with a label matching any
  `--label scheme=value`, keeping only images: contents whose detected
  `format` is `jpeg`, `png`, `webp`, `gif`, `avif` or `heic` (owner,
  2026-12-01: trash files such as `.DS_Store` and `Thumbs.db` "can go
  away"). `--all-files` keeps every format, but even then OS trash is
  never exported: `.DS_Store`, `._*` (AppleDouble), `Thumbs.db`,
  `ehthumbs.db`, `desktop.ini`, and anything under `.Spotlight-V100`,
  `.Trashes`, `.fseventsd` or `__MACOSX` *(design call)*. Excluded files
  are counted in the report and get no `labels.csv` rows. Selected
  entries are grouped by content hash: each distinct content is written
  once.
- **Ingest is unchanged by this:** trash files are still stored and
  labelled, so a snapshot still restores byte for byte.
- **Layout:**

  ```
  <dest>/
    cat/
      0001.jpg
      img_77.jpg
      3fa9c2d1-0001.jpg
    dog/
      ...
    labels.csv
    export.json
  ```

  - The folder is the label value of the first `--label` (in command-line
    order) that the content matches.
  - The file name is the original name of the content's first entry
    matching *that same* `--label` (ordered by snapshot start time, then
    path).
  - **Name clashes** are decided after case folding and Unicode
    normalization, always, whatever filesystem the export goes to
    *(design call: the output is then identical everywhere and never
    refused by a case-insensitive filesystem such as default APFS)*. If
    two different contents would get the same folded path, each later
    one is prefixed with the first 8 hex digits of its content hash. Two
    label values that differ only in case (`Cat`, `cat`) are different
    classes; the later folder gets the suffix `-` plus the first 8 hex
    digits of the BLAKE3 of the value. The rest of each name is written
    as stored, as bytes.
- **`labels.csv`:** a header row, then one row for every label of every
  in-scope entry whose content was exported, including labels in other
  schemes and on other entries with the same content. Columns:
  `file` (path inside `<dest>`), `scheme`, `value`, `snapshot` (id),
  `dataset` (the snapshot's note if set, else its source root),
  `original_path`. Standard CSV quoting; non-UTF-8 paths are written with
  the same escaping wmk uses when displaying paths. Rows are sorted by
  `file`, then `snapshot`, then `original_path`, then `scheme`, so the
  same export from the same repository produces the same file.
- **`export.json`:** the wmk version, the selectors, the snapshots in
  scope, and counts, so an export can be repeated.
- **Writing:** like restore. Nothing is written until checks pass (the
  destination must not exist, enough free space). Everything is built in
  `<dest>.wmk-partial-<id>`, every unit and every whole file is checked
  against its BLAKE3, and the folder is renamed into place at the end. A
  failure leaves the partial folder for inspection. Files get the mode and
  mtime of their first matching entry.
- **Report:** files and bytes written, label rows, how many files carry
  labels from more than one dataset, and any selector that matched
  nothing.

### Documentation

The README gains labelling at ingest, `wmk label`, `wmk export`, and SQL
examples for "all files labelled class=X" and "every label of a content".

## Constraints

- Packs are only appended to; nothing in this design rewrites them.
- Memory is bounded independently of repository size: label rows are
  computed and written as entries stream; export groups by content hash
  in the catalog, not in memory.
- `recover`'s rebuilt catalog must have the same `label` rows as the
  original, including after relabels (tested).
- Public repository: no host names, user names or personal paths in
  committed files or tests.
- New commands and a format version: the release is 0.4.0.

## Left to the builder

- How export orders its work for throughput (by pack offset, as restore
  does, or by content).
- The exact report and `--json` fields, following existing commands.
- Whether label rows at ingest are written by the existing catalog writer
  or in a pass after entries are committed, provided they share the
  snapshot's transaction.
