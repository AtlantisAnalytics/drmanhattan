mod common;

use common::TreeBuilder;
use drmanhattan_core::catalog::Catalog;
use drmanhattan_core::display::display_bytes;
use drmanhattan_core::export::plan::{plan, ExportOptions, ExportPlan, Selector};
use drmanhattan_core::ids::{Hash32, Id};
use drmanhattan_core::ingest::{self, IngestOptions};
use drmanhattan_core::labels::LabelPattern;
use drmanhattan_core::repo::Repo;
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
        let opts = ExportOptions {
            selectors: selectors
                .iter()
                .map(|s| Selector::parse(s).unwrap())
                .collect(),
            snapshots: Vec::new(),
            all_files,
            workers: 1,
        };
        plan(&self.catalog(), &opts)
    }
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
}
