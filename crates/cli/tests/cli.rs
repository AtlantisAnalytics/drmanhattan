use assert_cmd::Command;
use predicates::prelude::*;

fn wmk() -> Command {
    let mut cmd = Command::cargo_bin("wmk").unwrap();
    cmd.env_remove("WMK_REPO");
    cmd
}

#[test]
fn help_first_line() {
    wmk()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::starts_with(
        "wmk (watchmaker): disassemble directories into storage units and rebuild them exactly\n",
    ));
}

/// `wmk --help` lists `label` right after `ingest`, which makes the
/// snapshots it relabels.
#[test]
fn help_lists_label_after_ingest() {
    let out = wmk().arg("--help").output().unwrap();
    let help = String::from_utf8(out.stdout).unwrap();
    let commands: Vec<&str> = help
        .lines()
        .skip_while(|l| !l.starts_with("Commands:"))
        .skip(1)
        .take_while(|l| !l.is_empty())
        .filter_map(|l| l.split_whitespace().next())
        .collect();
    let at = |name: &str| commands.iter().position(|c| *c == name);
    assert_eq!(at("label").map(|i| i - 1), at("ingest"), "{commands:?}");
}

#[test]
fn init_then_init_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    wmk().arg("init").arg(&repo).assert().success();
    assert!(repo.join("wmk.toml").is_file());
    wmk()
        .arg("init")
        .arg(&repo)
        .assert()
        .code(1)
        .stderr(predicate::str::contains("not empty"));
}

// ---- inspection commands ----

use serde_json::Value;
use std::path::Path;

fn run_json(repo: &Path, args: &[&str]) -> Value {
    let out = wmk()
        .arg("--repo")
        .arg(repo)
        .arg("--json")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

/// init + ingest of a small tree with three identical 100 KiB files.
fn inspect_repo(tmp: &Path) -> std::path::PathBuf {
    let repo = tmp.join("r");
    let src = tmp.join("src");
    std::fs::create_dir_all(src.join("sub")).unwrap();
    let big: Vec<u8> = (0..100 * 1024u32).map(|i| (i * 7 % 251) as u8).collect();
    std::fs::write(src.join("a.bin"), &big).unwrap();
    std::fs::write(src.join("b.bin"), &big).unwrap();
    std::fs::write(src.join("sub/c.bin"), &big).unwrap();
    wmk().arg("init").arg(&repo).assert().success();
    wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("ingest")
        .arg(&src)
        .assert()
        .success();
    repo
}

#[test]
fn ls_shows_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let v = run_json(&repo, &["ls"]);
    let arr = v.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["status"], "complete");
    for k in [
        "id",
        "source_root",
        "started_at",
        "completed_at",
        "entry_count",
        "file_bytes",
        "manifest_hash",
        "note",
    ] {
        assert!(arr[0].get(k).is_some(), "missing key {k}");
    }
    let human = wmk().arg("--repo").arg(&repo).arg("ls").output().unwrap();
    assert!(human.status.success());
    assert!(String::from_utf8_lossy(&human.stdout).contains("complete"));
}

#[test]
fn show_root_children() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let v = run_json(&repo, &["show", "latest"]);
    let names: Vec<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["a.bin", "b.bin", "sub"]);
    assert_eq!(v[2]["kind"], "dir");
    assert_eq!(v[0]["size"], 100 * 1024);
    let sub = run_json(&repo, &["show", "latest", "sub"]);
    assert_eq!(sub[0]["name"], "c.bin");
}

#[test]
fn stats_dedup() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let v = run_json(&repo, &["stats"]);
    let ratio = v["dedup_ratio"].as_f64().unwrap();
    assert!((ratio - 3.0).abs() < 0.01, "dedup_ratio {ratio}");
    assert_eq!(v["snapshots"], 1);
    assert_eq!(v["logical_bytes"], 3 * 100 * 1024);
    assert!(v["storage_ratio"].as_f64().unwrap() > 0.0);
}

#[test]
fn resolve_and_cat() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let shown = run_json(&repo, &["show", "latest"]);
    let id = shown[0]["id"].as_str().unwrap().to_string();
    let r = run_json(&repo, &["resolve", &id]);
    assert_eq!(r["path"], "a.bin");
    assert_eq!(r["entry_id"], id.as_str());
    assert_eq!(r["kind"], "file");
    let want = std::fs::read(tmp.path().join("src/a.bin")).unwrap();
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["cat", &id])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(out.stdout, want);
    // by content hash
    let hash = shown[0]["content_hash"].as_str().unwrap();
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["cat", hash])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(out.stdout, want);
}

#[test]
fn cat_rejects_dir_unknown_and_garbage() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let shown = run_json(&repo, &["show", "latest"]);
    let dir_id = shown[2]["id"].as_str().unwrap();
    for arg in [dir_id, "not-an-id", &"0".repeat(64)] {
        let out = wmk()
            .arg("--repo")
            .arg(&repo)
            .args(["cat", arg])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "cat {arg}");
        assert!(out.stdout.is_empty());
    }
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["resolve", "00000000-0000-7000-8000-000000000000"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn find_by_content() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let shown = run_json(&repo, &["show", "latest"]);
    let hash = shown[0]["content_hash"].as_str().unwrap();
    let v = run_json(&repo, &["find", "--content", hash]);
    let mut paths: Vec<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["path"].as_str().unwrap())
        .collect();
    paths.sort();
    assert_eq!(paths, ["a.bin", "b.bin", "sub/c.bin"]);
    let none = run_json(&repo, &["find", "--content", &"0".repeat(64)]);
    assert_eq!(none.as_array().unwrap().len(), 0);
}

#[test]
fn cat_withheld_entry_exits_1() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = inspect_repo(tmp.path());
    let shown = run_json(&repo, &["show", "latest"]);
    assert_eq!(shown[0]["name"], "a.bin");
    let id = shown[0]["id"].as_str().unwrap().to_string();
    let conn = rusqlite::Connection::open(repo.join("catalog.sqlite")).unwrap();
    let n = conn
        .execute(
            "UPDATE entry SET status = 'screened_out', content_hash = NULL \
             WHERE path = CAST('a.bin' AS BLOB)",
            [],
        )
        .unwrap();
    assert_eq!(n, 1);
    drop(conn);
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["cat", &id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("withheld"), "{stderr}");
}

#[test]
fn stats_empty_repo_is_zero() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    wmk().arg("init").arg(&repo).assert().success();
    let v = run_json(&repo, &["stats"]);
    for k in [
        "snapshots",
        "entries",
        "contents",
        "units",
        "packs",
        "logical_bytes",
        "unique_bytes",
        "stored_bytes",
    ] {
        assert_eq!(v[k], 0, "{k}");
    }
    assert_eq!(v["dedup_ratio"].as_f64(), Some(0.0));
    assert_eq!(v["storage_ratio"].as_f64(), Some(0.0));
}

#[cfg(target_os = "linux")]
#[test]
fn show_non_utf8_name_escaped() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = tmp.path().join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join(std::ffi::OsStr::from_bytes(b"bad\xff")), b"x").unwrap();
    wmk().arg("init").arg(&repo).assert().success();
    wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("ingest")
        .arg(&src)
        .assert()
        .success();
    let v = run_json(&repo, &["show", "latest"]);
    let names: Vec<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["bad\\xff"]);
}

/// A name a terminal would act on (clear screen, fake second line).
const HOSTILE: &[u8] = b"a\x1b[2Jb\nfake";
const HOSTILE_SHOWN: &str = "a\\x1b[2Jb\\x0afake";

#[test]
fn hostile_names_are_escaped_in_human_and_json_output() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = tmp.path().join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join(std::ffi::OsStr::from_bytes(HOSTILE)), b"x").unwrap();
    wmk().arg("init").arg(&repo).assert().success();
    wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("ingest")
        .arg(&src)
        .assert()
        .success();
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["show", "latest"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains(HOSTILE_SHOWN), "{stdout:?}");
    assert!(!stdout.contains('\x1b'), "raw ESC in {stdout:?}");
    assert_eq!(stdout.lines().count(), 1, "{stdout:?}");
    let v = run_json(&repo, &["show", "latest"]);
    assert_eq!(v[0]["name"].as_str().unwrap(), HOSTILE_SHOWN);
}

#[test]
fn hostile_paths_are_escaped_in_error_text() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let missing = tmp.path().join(std::ffi::OsStr::from_bytes(HOSTILE));
    let out = wmk().arg("manifest").arg(&missing).output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains(HOSTILE_SHOWN), "{stderr:?}");
    assert!(!stderr.contains('\x1b'), "raw ESC in {stderr:?}");
    assert_eq!(stderr.lines().count(), 1, "{stderr:?}");
}

// ---- labels ----

fn label_src(tmp: &Path) -> std::path::PathBuf {
    let src = tmp.join("src");
    std::fs::create_dir_all(src.join("cat/sub")).unwrap();
    std::fs::create_dir_all(src.join("dog")).unwrap();
    std::fs::write(src.join("cat/a.jpg"), b"aaa").unwrap();
    std::fs::write(src.join("cat/sub/b.jpg"), b"bbb").unwrap();
    std::fs::write(src.join("dog/c.jpg"), b"ccc").unwrap();
    std::fs::write(src.join("README.txt"), b"readme").unwrap();
    src
}

#[test]
fn ingest_labels_flag() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = label_src(tmp.path());
    wmk().arg("init").arg(&repo).assert().success();
    let v = run_json(
        &repo,
        &["ingest", src.to_str().unwrap(), "--labels", "{class}/**"],
    );
    assert_eq!(v["labelled_files"], 3);
    assert_eq!(v["label_not_utf8"], serde_json::json!([]));
}

#[test]
fn ingest_rejects_bad_pattern() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = label_src(tmp.path());
    wmk().arg("init").arg(&repo).assert().success();
    wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("ingest")
        .arg(&src)
        .arg("--labels")
        .arg("**/{x}")
        .assert()
        .code(1);
    let v = run_json(&repo, &["ls"]);
    assert_eq!(v.as_array().map(|a| a.len()), Some(0), "{v}");
    // Refused before the repository moved to format version 3.
    let toml = std::fs::read_to_string(repo.join("wmk.toml")).unwrap();
    assert!(toml.contains("format_version = 2"), "{toml}");
}

#[test]
fn label_command() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = label_src(tmp.path());
    wmk().arg("init").arg(&repo).assert().success();
    run_json(&repo, &["ingest", src.to_str().unwrap()]);
    let v = run_json(&repo, &["label", "latest", "--pattern", "{class}/**"]);
    assert_eq!(v["seq"], 1);
    assert_eq!(v["labelled_files"], 3);
    wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["label", "latest"])
        .assert()
        .code(2);
    let v = run_json(&repo, &["label", "latest", "--clear"]);
    assert_eq!(v["seq"], 2);
}

/// A label record recover cannot use is a lost record: exit 2, and the
/// human output names it as a label record.
#[test]
fn recover_reports_lost_label_record() {
    use drmanhattan_core::ids::{Hash32, Id};
    use drmanhattan_core::pack::{pack_path, RECORD_HEADER_LEN};
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("r");
    let src = label_src(tmp.path());
    wmk().arg("init").arg(&repo).assert().success();
    run_json(&repo, &["ingest", src.to_str().unwrap()]);
    let v = run_json(&repo, &["label", "latest", "--pattern", "{class}/**"]);
    let unit = Hash32::from_hex(v["unit"].as_str().unwrap()).unwrap();
    let (pack, offset): (Vec<u8>, i64) = rusqlite::Connection::open(repo.join("catalog.sqlite"))
        .unwrap()
        .query_row(
            "SELECT pack_id, pack_offset FROM unit WHERE hash = ?1",
            [unit.0.to_vec()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let pack = pack_path(
        &repo.join("packs"),
        Id::from_bytes(pack.try_into().unwrap()),
    );
    let mut perms = std::fs::metadata(&pack).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o644);
    std::fs::set_permissions(&pack, perms).unwrap();
    let mut bytes = std::fs::read(&pack).unwrap();
    bytes[offset as usize + RECORD_HEADER_LEN + 3] ^= 1;
    std::fs::write(&pack, &bytes).unwrap();

    wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("recover")
        .assert()
        .code(2)
        .stdout(predicate::str::contains(format!(
            "lost label record {}",
            unit.to_hex()
        )));
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("--json")
        .arg("recover")
        .assert()
        .code(2)
        .get_output()
        .stdout
        .clone();
    let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["lost"][0]["kind"], "label_record", "{v}");
    assert_eq!(v["lost"][0]["unit"], unit.to_hex(), "{v}");
}

// ---- export ----

/// A minimal JPEG start followed by `tag`, so it sniffs as `jpeg`.
fn jpeg(tag: &str) -> Vec<u8> {
    let mut b = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
    b.extend_from_slice(b"JFIF\0");
    b.extend_from_slice(tag.as_bytes());
    b
}

/// A repository with one snapshot of `cat/a.jpg` and `cat/b.jpg`, labelled
/// by `{class}/**`.
fn export_repo(tmp: &Path) -> std::path::PathBuf {
    let repo = tmp.join("r");
    let src = tmp.join("src");
    std::fs::create_dir_all(src.join("cat")).unwrap();
    std::fs::write(src.join("cat/a.jpg"), jpeg("a")).unwrap();
    std::fs::write(src.join("cat/b.jpg"), jpeg("b")).unwrap();
    wmk().arg("init").arg(&repo).assert().success();
    run_json(
        &repo,
        &["ingest", src.to_str().unwrap(), "--labels", "{class}/**"],
    );
    repo
}

#[test]
fn export_command() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = export_repo(tmp.path());
    let dest = tmp.path().join("out");
    let v = run_json(
        &repo,
        &["export", dest.to_str().unwrap(), "--label", "class=cat"],
    );
    assert_eq!(v["files"], 2);
    assert_eq!(v["label_lines"], 2);
    assert_eq!(v["unreadable"], serde_json::json!([]));
    assert_eq!(std::fs::read(dest.join("cat/a.jpg")).unwrap(), jpeg("a"));
    // The destination now exists, so a second export is refused.
    wmk()
        .arg("--repo")
        .arg(&repo)
        .args(["export", dest.to_str().unwrap(), "--label", "class=cat"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("destination exists"));
}

#[test]
fn export_exit_2_on_unreadable() {
    use drmanhattan_core::catalog::Catalog;
    use drmanhattan_core::pack::{pack_path, RECORD_HEADER_LEN};
    use drmanhattan_core::repo::Repo;
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let repo = export_repo(tmp.path());
    // Flip a payload byte of `cat/a.jpg`'s only unit.
    let r = Repo::open(&repo).unwrap();
    let cat = Catalog::open_readonly(&r.catalog_path()).unwrap();
    let snap = cat.resolve_snapshot("latest").unwrap();
    let content = cat
        .entry_by_path(snap, b"cat/a.jpg")
        .unwrap()
        .content_hash
        .unwrap();
    let unit = &cat.content_units(&content).unwrap()[0];
    let pack = pack_path(&r.packs_dir(), unit.pack_id);
    std::fs::set_permissions(&pack, std::fs::Permissions::from_mode(0o644)).unwrap();
    let mut bytes = std::fs::read(&pack).unwrap();
    bytes[unit.pack_offset as usize + RECORD_HEADER_LEN + 3] ^= 0x01;
    std::fs::write(&pack, &bytes).unwrap();

    let dest = tmp.path().join("out");
    let out = wmk()
        .arg("--repo")
        .arg(&repo)
        .arg("--json")
        .args(["export", dest.to_str().unwrap(), "--label", "class=cat"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["files"], 1);
    assert_eq!(v["unreadable"][0]["path"], "cat/a.jpg");
    assert!(dest.join("cat/b.jpg").is_file());
    assert!(!dest.join("cat/a.jpg").exists());
}
