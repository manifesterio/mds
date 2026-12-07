use std::{collections::BTreeSet, fs, path::Path};

use libtest_mimic::{Failed, Trial};

/// A test that fails, naming the file, when a file in `tests/it` is not declared in `main.rs`.
pub fn trial() -> Trial {
    Trial::test(
        "declared::every_file_in_tests_it_is_declared_in_main",
        || {
            let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it");
            let main = fs::read_to_string(dir.join("main.rs"))
                .map_err(|e| Failed::from(format!("read main.rs: {e}")))?;
            let declared: BTreeSet<&str> = main
                .lines()
                .filter_map(|line| line.trim().strip_prefix("pub mod ")?.strip_suffix(';'))
                .collect();
            let entries =
                fs::read_dir(&dir).map_err(|e| Failed::from(format!("read tests/it: {e}")))?;
            let mut missing = Vec::new();
            for entry in entries {
                let path = entry
                    .map_err(|e| Failed::from(format!("read an entry: {e}")))?
                    .path();
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                let is_rs = path.extension().is_some_and(|e| e == "rs");
                if (is_rs && stem != "main" || path.is_dir()) && !declared.contains(stem) {
                    missing.push(path.display().to_string());
                }
            }
            if missing.is_empty() {
                Ok(())
            } else {
                Err(Failed::from(format!(
                    "files in tests/it that main.rs does not declare with `pub mod <file>;`: {missing:?}"
                )))
            }
        },
    )
}
