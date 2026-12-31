//! End-to-end tests of the `manifester` process against real pulicat backends. One test binary
//! for the crate: every file in this folder is declared below, and a test fails on a file that is
//! not. Tests that need a backend run only when `POSTGRES_URL` (`PostgreSQL`),
//! `DYNAMO_ENDPOINT` (`DynamoDB` Local) or `S3_ENDPOINT` (an S3-compatible server, such as
//! `http://localhost:8333`, with the bucket `S3_BUCKET`, default `pulicat`, already created) is
//! set; otherwise the test says so and passes.
pub mod both_roles;
pub mod common;
pub mod delete;
pub mod produce;
pub mod separate_roles;

use std::collections::BTreeSet;
use std::path::Path;

/// The modules a source file declares with `mod name;` or `pub mod name;`.
fn declared_modules(source: &str) -> BTreeSet<String> {
    source
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            let line = line.strip_prefix("pub ").unwrap_or(line);
            line.strip_prefix("mod ")?.strip_suffix(';')
        })
        .map(str::to_owned)
        .collect()
}

/// The modules this folder holds: each `name.rs` besides `main.rs`, and each folder `name/` that
/// has a `mod.rs`.
fn modules_on_disk(folder: &Path) -> BTreeSet<String> {
    let entries = std::fs::read_dir(folder)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", folder.display()));
    entries
        .map(|entry| entry.unwrap().path())
        .filter_map(|path| {
            let name = path.file_stem()?.to_str()?.to_owned();
            let is_module = if path.is_dir() {
                path.join("mod.rs").is_file()
            } else {
                path.extension().is_some_and(|ext| ext == "rs") && name != "main"
            };
            is_module.then_some(name)
        })
        .collect()
}

#[test]
fn every_test_file_is_declared() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it");
    let main = std::fs::read_to_string(folder.join("main.rs")).unwrap();
    let declared = declared_modules(&main);
    let undeclared: Vec<_> = modules_on_disk(&folder)
        .difference(&declared)
        .cloned()
        .collect();
    assert!(
        undeclared.is_empty(),
        "tests/it/main.rs does not declare these test files: {undeclared:?}; add `pub mod <name>;`"
    );
}

#[test]
fn an_undeclared_module_is_noticed() {
    let declared = declared_modules("pub mod a;\n    mod b;\n// mod c;\nuse d;\n");
    assert_eq!(declared, BTreeSet::from(["a".to_owned(), "b".to_owned()]));
}
