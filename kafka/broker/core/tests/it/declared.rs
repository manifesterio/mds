use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

#[test]
fn every_file_in_tests_it_is_declared_in_main() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it");
    let main = fs::read_to_string(dir.join("main.rs")).expect("read tests/it/main.rs");
    let declared: BTreeSet<&str> = main
        .lines()
        .filter_map(|line| line.trim().strip_prefix("pub mod ")?.strip_suffix(';'))
        .collect();
    let mut missing = Vec::new();
    for entry in fs::read_dir(&dir).expect("read tests/it") {
        let path = entry.expect("read an entry of tests/it").path();
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let is_rs = path.extension().is_some_and(|e| e == "rs");
        if (is_rs && stem != "main" && !declared.contains(stem))
            || (path.is_dir() && !declared.contains(stem))
        {
            missing.push(path.file_name().map(|n| n.to_string_lossy().into_owned()));
        }
    }
    assert!(
        missing.is_empty(),
        "files in tests/it that main.rs does not declare with `pub mod <file>;`: {missing:?}"
    );
}
