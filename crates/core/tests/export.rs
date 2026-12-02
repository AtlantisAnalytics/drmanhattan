mod common;

use common::{first_unit, flip_unit, TreeBuilder};
use drmanhattan_core::catalog::Catalog;
use drmanhattan_core::display::display_bytes;
use drmanhattan_core::error::Result;
use drmanhattan_core::export::plan::{plan, ExportOptions, ExportPlan, Selector};
use drmanhattan_core::export::{self, ExportReport};
use drmanhattan_core::ids::{Hash32, Id};
use drmanhattan_core::ingest::{self, IngestOptions};
use drmanhattan_core::labels::LabelPattern;
use drmanhattan_core::repo::Repo;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// A minimal JPEG start (SOI + APP0 marker) followed by `tag`, so contents
/// sniff as `jpeg` and differ by tag.
fn jpeg(tag: &str) -> Vec<u8> {
    let mut b = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
    b.extend_from_slice(b"JFIF\0");
    b.extend_from_slice(tag.as_bytes());
    b
}

struct Fixture {
    tmp: TempDir,
    repo: Repo,
    trees: usize,
}

impl Fixture {
    fn new() -> Fixture {
        let tmp = tempfile::tempdir().unwrap();
        let repo = Repo::init(&tmp.path().join("r")).unwrap();
        Fixture {
            tmp,
            repo,
            trees: 0,
        }
    }

    /// Build a fresh source tree with `files` and ingest it as a new
    /// snapshot labelled by `pattern`.
    fn ingest(
        &mut self,
        files: &[(&[u8], &[u8])],
        pattern: &str,
        note: Option<&str>,
        build: impl FnOnce(&mut TreeBuilder),
    ) -> Id {
        self.trees += 1;
        let src: PathBuf = self.tmp.path().join(format!("src{}", self.trees));
        std::fs::create_dir(&src).unwrap();
        let mut t = TreeBuilder::new(&src);
        for (p, b) in files {
            t.file(p, b);
        }
        build(&mut t);
        t.finish();
        self.ingest_dir(&src, pattern, note)
    }

    fn ingest_dir(&self, src: &Path, pattern: &str, note: Option<&str>) -> Id {
        let opts = IngestOptions {
            workers: 2,
            note: note.map(str::to_string),
            labels: Some(LabelPattern::parse(pattern).unwrap()),
            ..IngestOptions::default()
        };
        ingest::run(&self.repo, src, &opts).unwrap().snapshot
    }

    fn catalog(&self) -> Catalog {
        Catalog::open_readonly(&self.repo.catalog_path()).unwrap()
    }

    fn plan(
        &self,
        selectors: &[&str],
        all_files: bool,
    ) -> drmanhattan_core::error::Result<ExportPlan> {
        plan(&self.catalog(), &options(selectors, all_files))
    }

    fn export(&self, dest: &Path, selectors: &[&str]) -> Result<ExportReport> {
        export::run(&self.repo, dest, &options(selectors, false))
    }
}

fn options(selectors: &[&str], all_files: bool) -> ExportOptions {
    ExportOptions {
        selectors: selectors
            .iter()
            .map(|s| Selector::parse(s).unwrap())
            .collect(),
        snapshots: Vec::new(),
        all_files,
        workers: 2,
    }
}

/// Every name in `dir`, sorted.
fn listing(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

/// Every file under `dir`, relative to it, sorted.
fn files_under(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let rel = p.strip_prefix(dir).unwrap();
                out.push(rel.to_string_lossy().into_owned());
            }
        }
    }
    out.sort();
    out
}

fn csv(dest: &Path) -> String {
    std::fs::read_to_string(dest.join("labels.csv")).unwrap()
}

fn paths(p: &ExportPlan) -> Vec<String> {
    let mut v: Vec<String> = p
        .files
        .iter()
        .map(|f| String::from_utf8(f.rel_path.clone()).unwrap())
        .collect();
    v.sort();
    v
}

#[test]
fn selector_parse() {
    let s = Selector::parse("class=cat").unwrap();
    assert_eq!((s.scheme.as_str(), s.value.as_str()), ("class", "cat"));
    let s = Selector::parse("a=b=c").unwrap();
    assert_eq!((s.scheme.as_str(), s.value.as_str()), ("a", "b=c"));
    for bad in ["", "class", "=cat", "class=", "="] {
        assert!(Selector::parse(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn export_one_copy_per_content() {
    let mut fx = Fixture::new();
    let img = jpeg("x");
    let a = fx.ingest(&[(b"cat/x.jpg", &img)], "{class}/**", None, |_| {});
    let b = fx.ingest(&[(b"cat/x.jpg", &img)], "{class}/**", None, |_| {});
    let p = fx.plan(&["class=cat"], false).unwrap();
    assert_eq!(paths(&p), ["cat/x.jpg"]);
    assert_eq!(p.files[0].content, Hash32::of(&img));
    assert_eq!(p.lines.len(), 2);
    let cat = fx.catalog();
    for (line, snap) in p.lines.iter().zip([a, b]) {
        assert_eq!(line.file.as_deref(), Some(&b"cat/x.jpg"[..]));
        assert_eq!(
            (line.scheme.as_str(), line.value.as_str()),
            ("class", "cat")
        );
        assert_eq!(line.snapshot, snap);
        assert_eq!(line.original_path, b"cat/x.jpg");
        // No note: the dataset is the source root as displayed.
        let root = cat.snapshot(snap).unwrap().source_root;
        assert_eq!(line.dataset, display_bytes(&root));
    }
    assert!(p.unmatched.is_empty());
    assert_eq!((p.excluded_non_image, p.excluded_trash), (0, 0));
}

#[test]
fn export_folder_and_name_follow_first_matching_selector() {
    let mut fx = Fixture::new();
    let img = jpeg("same");
    fx.ingest(&[(b"dog/a.jpg", &img)], "{class}/**", None, |t| {
        t.mode(b"dog/a.jpg", 0o644)
            .mtime(b"dog/a.jpg", 1_000_000_000);
    });
    fx.ingest(&[(b"cat/b.jpg", &img)], "{class}/**", None, |t| {
        t.mode(b"cat/b.jpg", 0o600)
            .mtime(b"cat/b.jpg", 2_000_000_007);
    });
    let p = fx.plan(&["class=cat", "class=dog"], false).unwrap();
    assert_eq!(paths(&p), ["cat/b.jpg"]);
    // Mode and mtime come from the naming entry.
    assert_eq!(p.files[0].mode & 0o7777, 0o600);
    assert_eq!(p.files[0].mtime_ns, 2_000_000_007);
    let mut values: Vec<&str> = p.lines.iter().map(|l| l.value.as_str()).collect();
    values.sort();
    assert_eq!(values, ["cat", "dog"]);
    assert!(p
        .lines
        .iter()
        .all(|l| l.file.as_deref() == Some(&b"cat/b.jpg"[..])));
}

#[test]
fn export_names_clash_by_folded_form() {
    // APFS folds case and normalization by default, so each name that
    // clashes with another lives in a tree of its own.
    let nfc = "\u{e9}.jpg";
    let nfd = "e\u{301}.jpg";
    let mut fx = Fixture::new();
    let f = |fx: &mut Fixture, path: String, tag: &str| {
        fx.ingest(&[(path.as_bytes(), &jpeg(tag))], "{class}/**", None, |_| {})
    };
    f(&mut fx, "cat/IMG_1.JPG".into(), "1");
    f(&mut fx, "cat/img_1.jpg".into(), "2");
    f(&mut fx, "Cat/z.jpg".into(), "3");
    f(&mut fx, format!("cat/{nfc}"), "4");
    f(&mut fx, format!("cat/{nfd}"), "5");
    let p = fx.plan(&["class=cat", "class=Cat"], false).unwrap();
    let h8 = |tag: &str| Hash32::of(&jpeg(tag)).to_hex()[..8].to_string();
    let cat_suffix = &Hash32::of(b"Cat").to_hex()[..8];
    let mut want = vec![
        "cat/IMG_1.JPG".to_string(),
        format!("cat/{}-img_1.jpg", h8("2")),
        format!("Cat-{cat_suffix}/z.jpg"),
        format!("cat/{nfc}"),
        format!("cat/{}-{nfd}", h8("5")),
    ];
    want.sort();
    assert_eq!(paths(&p), want);

    // With the selectors the other way round, `Cat` claims the plain name.
    let p = fx.plan(&["class=Cat", "class=cat"], false).unwrap();
    let cat_suffix = &Hash32::of(b"cat").to_hex()[..8];
    assert!(paths(&p).contains(&"Cat/z.jpg".to_string()));
    assert!(paths(&p).contains(&format!("cat-{cat_suffix}/IMG_1.JPG")));
}

/// A final capital sigma folds like a small sigma, as on APFS, not to the
/// final form `str::to_lowercase` gives it, so these two names clash.
#[test]
fn export_names_clash_on_final_sigma() {
    let mut fx = Fixture::new();
    let f = |fx: &mut Fixture, path: &str, tag: &str| {
        fx.ingest(&[(path.as_bytes(), &jpeg(tag))], "{class}/**", None, |_| {})
    };
    f(&mut fx, "cat/ΟΔΟΣ_1.jpg", "1");
    f(&mut fx, "cat/οδοσ_1.jpg", "2");
    let p = fx.plan(&["class=cat"], false).unwrap();
    let h8 = Hash32::of(&jpeg("2")).to_hex()[..8].to_string();
    let mut want = vec!["cat/ΟΔΟΣ_1.jpg".to_string(), format!("cat/{h8}-οδοσ_1.jpg")];
    want.sort();
    assert_eq!(paths(&p), want);
}

#[test]
fn export_images_only_by_default() {
    let mut fx = Fixture::new();
    let img = jpeg("x");
    fx.ingest(
        &[
            (b"cat/notes.txt", b"some notes\n"),
            (b"cat/.DS_Store", b"\0\0\0\x01Bud1"),
            (b"cat/x.jpg", &img),
        ],
        "{class}/**",
        None,
        |_| {},
    );
    let p = fx.plan(&["class=cat"], false).unwrap();
    assert_eq!(paths(&p), ["cat/x.jpg"]);
    assert_eq!((p.excluded_non_image, p.excluded_trash), (1, 1));
    // Excluded files get no lines.
    assert_eq!(p.lines.len(), 1);
    assert_eq!(p.lines[0].original_path, b"cat/x.jpg");

    let p = fx.plan(&["class=cat"], true).unwrap();
    assert_eq!(paths(&p), ["cat/notes.txt", "cat/x.jpg"]);
    assert_eq!((p.excluded_non_image, p.excluded_trash), (0, 1));
    assert_eq!(p.lines.len(), 2);

    // Anything under `__MACOSX` is trash too.
    fx.ingest(
        &[(b"__MACOSX/cat/y.jpg", &jpeg("y"))],
        "*/{class}/**",
        None,
        |_| {},
    );
    let p = fx.plan(&["class=cat"], true).unwrap();
    assert_eq!(paths(&p), ["cat/notes.txt", "cat/x.jpg"]);
    assert_eq!(p.excluded_trash, 2);
}

#[test]
fn export_unmatched_selector_reported() {
    let mut fx = Fixture::new();
    fx.ingest(&[(b"cat/x.jpg", &jpeg("x"))], "{class}/**", None, |_| {});
    let p = fx.plan(&["class=zebra", "class=cat"], false).unwrap();
    assert_eq!(paths(&p), ["cat/x.jpg"]);
    assert_eq!(p.unmatched, vec![Selector::parse("class=zebra").unwrap()]);
}

#[test]
fn export_nothing_selected_fails() {
    let mut fx = Fixture::new();
    fx.ingest(&[(b"cat/x.jpg", &jpeg("x"))], "{class}/**", None, |_| {});
    let err = fx.plan(&["class=zebra"], false).unwrap_err();
    assert!(err.to_string().contains("nothing to export"), "{err}");
    // A selector that matches only excluded files selects nothing too.
    let mut fx = Fixture::new();
    fx.ingest(&[(b"cat/n.txt", b"text\n")], "{class}/**", None, |_| {});
    let err = fx.plan(&["class=cat"], false).unwrap_err();
    assert!(err.to_string().contains("nothing to export"), "{err}");
}

#[test]
fn export_lines_sorted_and_dataset_named() {
    let mut fx = Fixture::new();
    let one = jpeg("one");
    let snap = fx.ingest(
        &[
            (b"val/cat/a2.jpg", &one),
            (b"train/cat/b.jpg", &jpeg("two")),
            (b"train/cat/a.jpg", &one),
            (b"train/dog/c.jpg", &jpeg("three")),
        ],
        "{split}/{class}/**",
        Some("set-A"),
        |_| {},
    );
    let p = fx.plan(&["class=cat"], false).unwrap();
    assert_eq!(paths(&p), ["cat/a.jpg", "cat/b.jpg"]);
    assert!(p.lines.iter().all(|l| l.dataset == "set-A"));
    assert!(p.lines.iter().all(|l| l.snapshot == snap));
    let got: Vec<(String, String, String, String)> = p
        .lines
        .iter()
        .map(|l| {
            (
                String::from_utf8(l.file.clone().unwrap()).unwrap(),
                String::from_utf8(l.original_path.clone()).unwrap(),
                l.scheme.clone(),
                l.value.clone(),
            )
        })
        .collect();
    let want: Vec<(String, String, String, String)> = [
        ("cat/a.jpg", "train/cat/a.jpg", "class", "cat"),
        ("cat/a.jpg", "train/cat/a.jpg", "split", "train"),
        ("cat/a.jpg", "val/cat/a2.jpg", "class", "cat"),
        ("cat/a.jpg", "val/cat/a2.jpg", "split", "val"),
        ("cat/b.jpg", "train/cat/b.jpg", "class", "cat"),
        ("cat/b.jpg", "train/cat/b.jpg", "split", "train"),
    ]
    .iter()
    .map(|(a, b, c, d)| (a.to_string(), b.to_string(), c.to_string(), d.to_string()))
    .collect();
    assert_eq!(got, want);
}

#[test]
fn export_named_snapshots_limit_scope() {
    let mut fx = Fixture::new();
    let a = fx.ingest(&[(b"cat/a.jpg", &jpeg("a"))], "{class}/**", None, |_| {});
    fx.ingest(&[(b"cat/b.jpg", &jpeg("b"))], "{class}/**", None, |_| {});
    let opts = ExportOptions {
        selectors: vec![Selector::parse("class=cat").unwrap()],
        snapshots: vec![a],
        all_files: false,
        workers: 1,
    };
    let p = plan(&fx.catalog(), &opts).unwrap();
    assert_eq!(paths(&p), ["cat/a.jpg"]);
    assert!(p.lines.iter().all(|l| l.snapshot == a));
    assert_eq!(p.snapshots, [a]);
}

// ---- writing ----

const HEADER: &str = "file,scheme,value,snapshot,dataset,original_path";

#[test]
fn export_writes_tree_csv_and_json() {
    let mut fx = Fixture::new();
    let (a, b, c) = (jpeg("a"), jpeg("b"), jpeg("c"));
    let s1 = fx.ingest(
        &[
            (b"cat/a.jpg", &a),
            (b"cat/b.jpg", &b),
            (b"dog/d.jpg", &jpeg("d")),
        ],
        "{class}/**",
        None,
        |t| {
            t.mode(b"cat/a.jpg", 0o640)
                .mtime(b"cat/a.jpg", 1_500_000_000_123_456_789);
        },
    );
    // Overlaps the first: the same content as `cat/a.jpg` under another name.
    let s2 = fx.ingest(
        &[(b"cat/a2.jpg", &a), (b"cat/c.jpg", &c)],
        "{class}/**",
        Some("set-B"),
        |_| {},
    );
    let dest = fx.tmp.path().join("out");
    let r = fx.export(&dest, &["class=cat"]).unwrap();

    assert_eq!(
        files_under(&dest),
        [
            "cat/a.jpg",
            "cat/b.jpg",
            "cat/c.jpg",
            "export.json",
            "labels.csv"
        ]
    );
    for (name, bytes) in [("a.jpg", &a), ("b.jpg", &b), ("c.jpg", &c)] {
        assert_eq!(&std::fs::read(dest.join("cat").join(name)).unwrap(), bytes);
    }
    let md = std::fs::metadata(dest.join("cat/a.jpg")).unwrap();
    assert_eq!(md.permissions().mode() & 0o777, 0o640);
    let mtime = filetime::FileTime::from_last_modification_time(&md);
    assert_eq!(
        (mtime.unix_seconds(), mtime.nanoseconds()),
        (1_500_000_000, 123_456_789)
    );
    for d in [dest.clone(), dest.join("cat")] {
        let mode = std::fs::metadata(&d).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755, "{}", d.display());
    }

    let root1 = display_bytes(&fx.catalog().snapshot(s1).unwrap().source_root);
    let text = csv(&dest);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines,
        [
            HEADER.to_string(),
            format!("cat/a.jpg,class,cat,{s1},{root1},cat/a.jpg"),
            format!("cat/a.jpg,class,cat,{s2},set-B,cat/a2.jpg"),
            format!("cat/b.jpg,class,cat,{s1},{root1},cat/b.jpg"),
            format!("cat/c.jpg,class,cat,{s2},set-B,cat/c.jpg"),
        ]
    );
    assert!(text.ends_with('\n'));

    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dest.join("export.json")).unwrap()).unwrap();
    assert_eq!(json["selectors"], serde_json::json!(["class=cat"]));
    let mut snaps = [s1.to_string(), s2.to_string()];
    snaps.sort();
    assert_eq!(json["snapshots"], serde_json::json!(snaps));
    assert_eq!(json["all_files"], false);
    assert_eq!(json["files"], 3);
    assert_eq!(json["bytes"], (a.len() + b.len() + c.len()) as u64);
    assert_eq!(json["label_lines"], 4);
    assert!(json["wmk_version"].is_string());

    assert_eq!((r.files, r.label_lines, r.multi_dataset_files), (3, 4, 1));
    assert_eq!(r.bytes, (a.len() + b.len() + c.len()) as u64);
    assert!(r.unreadable.is_empty() && r.unmatched.is_empty());
    assert!(
        !listing(fx.tmp.path())
            .iter()
            .any(|n| n.contains("wmk-partial")),
        "{:?}",
        listing(fx.tmp.path())
    );
}

#[test]
fn export_refuses_existing_destination() {
    let mut fx = Fixture::new();
    fx.ingest(&[(b"cat/x.jpg", &jpeg("x"))], "{class}/**", None, |_| {});
    let dest = fx.tmp.path().join("out");
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(fx.tmp.path().join("afile"), b"not a dir").unwrap();
    let before = listing(fx.tmp.path());
    let err = fx.export(&dest, &["class=cat"]).unwrap_err();
    assert!(err.to_string().contains("destination exists"), "{err}");
    assert!(listing(&dest).is_empty());
    // A missing parent, or a parent that is not a directory, is refused too.
    for bad in ["missing/out", "afile/out"] {
        let err = fx.export(&fx.tmp.path().join(bad), &["class=cat"]);
        assert!(err.is_err(), "{bad}");
    }
    assert_eq!(listing(fx.tmp.path()), before);
}

#[test]
fn export_skips_unreadable_and_reports() {
    let mut fx = Fixture::new();
    let s = fx.ingest(
        &[(b"cat/a.jpg", &jpeg("a")), (b"cat/b.jpg", &jpeg("b"))],
        "{class}/**",
        Some("set"),
        |_| {},
    );
    flip_unit(&fx.repo, &first_unit(&fx.repo, s, b"cat/a.jpg"));
    let dest = fx.tmp.path().join("out");
    let r = fx.export(&dest, &["class=cat"]).unwrap();
    assert_eq!(r.unreadable.len(), 1, "{:?}", r.unreadable);
    assert_eq!(r.unreadable[0].0, b"cat/a.jpg");
    assert_eq!((r.files, r.label_lines), (1, 2));
    assert_eq!(
        files_under(&dest),
        ["cat/b.jpg", "export.json", "labels.csv"]
    );
    let text = csv(&dest);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines,
        [
            HEADER.to_string(),
            format!(",class,cat,{s},set,cat/a.jpg"),
            format!("cat/b.jpg,class,cat,{s},set,cat/b.jpg"),
        ]
    );
    assert!(!listing(fx.tmp.path())
        .iter()
        .any(|n| n.contains("wmk-partial")));
}

#[test]
fn export_csv_quotes_commas() {
    let mut fx = Fixture::new();
    fx.ingest(
        &[(b"a,b/x.jpg", &jpeg("x")), (b"q\"t/y.jpg", &jpeg("y"))],
        "{class}/**",
        Some("set, with comma"),
        |_| {},
    );
    let dest = fx.tmp.path().join("out");
    fx.export(&dest, &["class=a,b", "class=q\"t"]).unwrap();
    let text = csv(&dest);
    assert!(text.contains("\"a,b/x.jpg\",class,\"a,b\","), "{text}");
    assert!(
        text.contains(",\"set, with comma\",\"a,b/x.jpg\"\n"),
        "{text}"
    );
    assert!(
        text.contains("\"q\"\"t/y.jpg\",class,\"q\"\"t\","),
        "{text}"
    );
    assert!(dest.join("a,b/x.jpg").is_file());
}

#[test]
fn export_deterministic() {
    let mut fx = Fixture::new();
    let shared = jpeg("shared");
    fx.ingest(
        &[
            (b"train/cat/1.jpg", &shared),
            (b"val/cat/2.jpg", &jpeg("2")),
        ],
        "{split}/{class}/**",
        Some("one"),
        |_| {},
    );
    fx.ingest(
        &[(b"cat/9.jpg", &shared), (b"dog/3.jpg", &jpeg("3"))],
        "{class}/**",
        Some("two"),
        |_| {},
    );
    let (d1, d2) = (fx.tmp.path().join("out1"), fx.tmp.path().join("out2"));
    fx.export(&d1, &["class=cat", "class=dog"]).unwrap();
    fx.export(&d2, &["class=cat", "class=dog"]).unwrap();
    for name in ["labels.csv", "export.json"] {
        assert_eq!(
            std::fs::read(d1.join(name)).unwrap(),
            std::fs::read(d2.join(name)).unwrap(),
            "{name}"
        );
    }
    assert_eq!(files_under(&d1), files_under(&d2));
}
