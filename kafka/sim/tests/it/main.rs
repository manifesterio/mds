pub mod clean;
pub mod planted_bugs;

/// Seeds per sweep: the `SIM_SEEDS` environment variable, or 500.
#[must_use]
pub fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(500)
}

#[test]
fn every_test_file_is_declared() {
    let main = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it/main.rs"))
        .expect("read main.rs");
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it");
    for entry in std::fs::read_dir(dir).expect("read tests/it") {
        let path = entry.expect("dir entry").path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .expect("file stem");
        if stem != "main" {
            assert!(
                main.contains(&format!("pub mod {stem};")),
                "tests/it/{stem}.rs is not declared in tests/it/main.rs"
            );
        }
    }
}
