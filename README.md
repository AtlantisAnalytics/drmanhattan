<p align="center">
  <img src="docs/assets/logo.png" alt="drmanhattan logo: an atom whose nucleus breaks apart into storage blocks" width="256">
</p>

# watchmaker (`wmk`)

watchmaker (`wmk`) disassembles directories into storage units and rebuilds
them exactly.

It walks a directory, records its exact structure (names as raw bytes,
modes, nanosecond mtimes, symlinks, hard links, extended attributes), gives
every entry a UUID, and splits file contents into content-defined chunks.
Identical chunks are stored once, compressed, in append-only pack files,
indexed by a SQLite catalog. Any snapshot can then be rebuilt byte for byte.

It is built for ML datasets made from scraped websites, including
hand-labelled folder-as-class datasets that must survive storage and come
back exactly.

## The guarantee

A restore is provably identical to what was ingested. Every snapshot has a
canonical manifest hash over its tree, names, modes, mtimes, sizes, content
hashes and link targets. `wmk manifest` computes the same hash from a live
directory, so you can check a restore yourself:

```sh
wmk init r
wmk --repo r ingest data/                 # prints the manifest hash
wmk --repo r restore latest out/
wmk manifest out/                         # same hash
```

Restore verifies every unit and every whole file against its BLAKE3 hash,
builds the tree in a partial directory and renames it into place only when
everything checked out. It refuses up front (writing nothing) if the
destination filesystem would alter the tree, for example by folding case or
normalizing Unicode names.

## Install

```sh
cargo install drmanhattan    # installs the `wmk` binary
```

The library is published separately as
[`drmanhattan-core`](https://crates.io/crates/drmanhattan-core).

## Build

Requires Rust stable at or above the crates' `rust-version` (1.87),
installed with [rustup](https://rustup.rs). The repository pins its
toolchain in `rust-toolchain.toml`.

```sh
cargo build --release        # binary: target/release/wmk
cargo test --all-features    # full test suite
```

Platforms: macOS (APFS) and Linux (ext4, xfs, btrfs).

## Commands

Every command takes `--repo <dir>` (or `WMK_REPO`) and `--json` for
machine-readable output.

| Command | What it does |
|---|---|
| `wmk init <dir>` | Create a new repository |
| `wmk ingest <dir>` | Snapshot a directory into the repository (`--workers N`; `--max-memory SIZE` caps buffered file data, default a quarter of RAM; `--labels PATTERN` labels files from folder names) |
| `wmk label <snapshot>` | Replace a snapshot's labels (`--pattern PATTERN`, or `--clear`) |
| `wmk export <dest>` | Write a new dataset from labelled files (`--label scheme=value`, repeatable; `--snapshot`, `--all-files`, `--workers N`) |
| `wmk manifest <dir>` | Compute the manifest hash of a live directory |
| `wmk restore <snapshot> <dest>` | Rebuild a snapshot byte-exact in a new directory (`--path`, `--hardlinks`, `--xattrs`) |
| `wmk verify [snapshot]` | Check that stored data is intact (`--quick` skips decompression; `--workers N` sets worker threads, 0 = one per CPU) |
| `wmk recover` | Rebuild the catalog from the pack files (`--workers N`); the old catalog is kept beside the new one. Exit 2 if any file, snapshot record or label record is damaged |
| `wmk diff <snapshot> <dir>` | Show path-level differences between a snapshot and a live directory |
| `wmk ls` | List snapshots |
| `wmk show <snapshot> [path]` | Browse a snapshot's tree |
| `wmk stats` | Repository totals and dedup ratios |
| `wmk resolve <entry-id>` | Look up an entry id: snapshot, path and content |
| `wmk find --content <hash>` | Find every entry with a given content hash |
| `wmk cat <entry-id or hash>` | Stream file bytes to stdout, verified as they stream |

A snapshot is named by `latest`, its full UUID, or a prefix of at least
8 hex characters.

Exit codes: 0 success, 1 error, 2 verification failure or differences found
(also: `restore` withheld damaged files, `recover` found damage or lost
snapshot or label records, or `export` skipped files it could not read back intact),
3 entries withheld by screening.

## Labels and export

### Labelling at ingest

Folder-as-class datasets carry their labels in folder names. `--labels`
turns those names into labels as the snapshot is taken:

```sh
wmk --repo r ingest data/ --labels '{class}/**'
```

A pattern matches the *folders* of each file's path inside the snapshot,
one component at a time; the file name itself is never matched. `{name}`
captures one folder name as label `name`, `*` skips one folder, any other
component must match a folder name exactly, and a final `**` matches any
depth below. So:

| Pattern | File | Labels |
|---|---|---|
| `{class}` | `cat/0001.jpg` | `class=cat` |
| `{class}` | `cat/sub/0002.jpg` | none (not directly in a class folder) |
| `{class}/**` | `cat/sub/0002.jpg` | `class=cat` |
| `{split}/{class}/**` | `train/cat/0001.jpg` | `split=train`, `class=cat` |

Folders, symlinks, and files the pattern does not match get no labels. A
captured folder name that is not valid UTF-8 is reported and left
unlabelled. Labels change nothing about the stored data: every file is
still stored and restored byte for byte.

A repository moves to format version 3 the first time it holds labels;
wmk 0.3 cannot open it. Repositories without labels stay at version 2.

### `wmk label`

```sh
wmk --repo r label latest --pattern '{split}/{class}/**'
wmk --repo r label latest --clear
```

`wmk label` replaces one snapshot's labels with those of a new pattern, or
removes them with `--clear`. Each relabel is also written to the packs, so
`wmk recover` brings back the latest labels, not the ones given at ingest.

### `wmk export`

```sh
wmk --repo r export cats-and-dogs/ --label class=cat --label class=dog
```

`wmk export` gathers every file labelled with any of the `--label`
selectors, across all complete and damaged snapshots (or only those named
with `--snapshot`), and writes one copy of each distinct content:

```
cats-and-dogs/
  cat/
    0001.jpg
    3fa9c2d1-0001.jpg
  dog/
    ...
  labels.csv
  export.json
```

- **Images only** by default: contents detected as JPEG, PNG, WebP, GIF,
  AVIF or HEIC. `--all-files` keeps every format. OS trash (`.DS_Store`,
  `._*`, `Thumbs.db`, `ehthumbs.db`, `desktop.ini`, and anything under
  `.Spotlight-V100`, `.Trashes`, `.fseventsd` or `__MACOSX`) is never
  exported.
- **Folder and name:** a file goes in the folder of the first `--label` it
  matches, under the name it had in the earliest snapshot that gave it that
  label. Names are compared ignoring case and Unicode normalization, so the
  export is the same on every filesystem; when two different files would
  share a name, the later one gets the first 8 hex digits of its content
  hash as a prefix.
- **`labels.csv`** has the header `file,scheme,value,snapshot,dataset,original_path`
  and one row for every label of every exported content, from every
  snapshot in scope, including labels in other schemes. `dataset` is the
  snapshot's note, or else its source folder. The rows are sorted, so the
  same export of the same repository gives the same file.
- **`export.json`** records the wmk version, the selectors, the snapshots
  in scope and the counts, so the export can be repeated.

Like restore, export checks every unit and every whole file against its
BLAKE3 hash, builds everything in `<dest>.wmk-partial-<id>`, and renames it
into place only at the end. The destination must not exist. A file whose
content cannot be read back intact is left out and named in the report,
its `labels.csv` rows keep an empty `file`, and the export exits with
code 2.

### Querying labels

Labels live in the catalog's `label` table, one row per file and scheme,
next to `entry` (one row per file, folder or symlink of each snapshot).
Open the catalog read-only with any SQLite client, for example
`sqlite3 -readonly r/catalog.sqlite`.

All files labelled `class=cat`, in every snapshot:

```sql
SELECT hex(e.snapshot_id) AS snapshot,
       CAST(e.path AS TEXT) AS path,
       hex(e.content_hash) AS content
FROM label l
JOIN entry e ON e.id = l.entry_id
WHERE l.scheme = 'class' AND l.value = 'cat';
```

Every label of one content, wherever it appears (use the hash that
`wmk show` or `wmk find` prints):

```sql
SELECT hex(e.snapshot_id) AS snapshot,
       CAST(e.path AS TEXT) AS path,
       l.scheme, l.value
FROM entry e
JOIN label l ON l.entry_id = e.id
WHERE e.content_hash = X'<64 hex digits>'
ORDER BY snapshot, path, l.scheme;
```

## v1 limits

- **Memory:** ingest still reads each file whole into memory, but the total
  held at once is capped (`--max-memory`, default a quarter of RAM). A
  single file larger than the cap is read on its own while other workers
  wait, so it still needs that much RAM. Streaming large files comes later
  (Plan 3).
- **No screening yet:** hash-list screening, provenance capture and `purge`
  are Plan 3.

## Moving or backing up a repository

Copy the whole repository folder while nothing is writing to it, then run
`wmk verify` on the other side. `wmk.toml` plus `packs/` is a complete backup:
if `catalog.sqlite` is lost or damaged, `wmk recover` rebuilds it from the
packs, keeping the old catalog beside the new one. Never run `wmk` over a
network file system.

Each `wmk recover` keeps the catalog it replaced as
`catalog.sqlite.pre-recover-<UTC time>`, with any `-wal` beside it. Keep
these files. A later recover reads them to tell bytes a pack once held
from an unfinished write, so without them, data lost from a pack can be
reported as a harmless torn tail. Each is about the size of the catalog.

`wmk recover` upgrades a repository to format version 2, which wmk 0.2
cannot open, or to version 3 if it holds labels, which wmk 0.3 cannot
open. In `recover --json`, each `lost` entry has a `kind`:
`snapshot_record` or `label_record`.

## Design

The full design, including the catalog schema, pack format and manifest
encoding, is in
[docs/superpowers/specs/2026-10-24-wmk-v1-design.md](docs/superpowers/specs/2026-10-24-wmk-v1-design.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
