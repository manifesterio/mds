pub mod checkers;
pub mod common;
pub mod fetch_checkers;
pub mod group_checkers;
pub mod groups;
pub mod planted;
pub mod produce_checkers;
pub mod removal_checkers;
pub mod replay;
pub mod scenarios;
pub mod seeds;

#[test]
fn every_test_file_is_declared() {
    let main = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it/main.rs"))
        .expect("read main.rs");
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it");
    for entry in std::fs::read_dir(dir).expect("read tests/it") {
        let path = entry.expect("a folder entry").path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .expect("a file stem");
        if stem != "main" {
            assert!(
                main.contains(&format!("pub mod {stem};")),
                "tests/it/{stem}.rs is not declared in tests/it/main.rs"
            );
        }
    }
}
