pub(crate) mod machine;

use std::fs;
use std::path::Path;

/// The cells of each row of the table under the heading that starts with `heading` in
/// `docs/kafka/compatibility.md`, without the header and separator rows.
#[track_caller]
pub(crate) fn table_rows(heading: &str) -> Vec<Vec<String>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/kafka/compatibility.md");
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let mut lines = text.lines();
    let found = lines.any(|line| line.starts_with("## ") && line[3..].starts_with(heading));
    assert!(
        found,
        "no heading starting with `## {heading}` in {}",
        path.display()
    );
    lines
        .take_while(|line| !line.starts_with("## "))
        .filter(|line| line.starts_with('|'))
        .skip(2)
        .map(|line| {
            line.trim()
                .trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().to_owned())
                .collect()
        })
        .collect()
}

/// Parses `0–11` (or `0-11`) into its two ends.
#[track_caller]
pub(crate) fn range(text: &str) -> (i16, i16) {
    let parts: Vec<&str> = text.split(['–', '-']).collect();
    let [min, max] = parts[..] else {
        panic!("expected a version range like `0–11`, got `{text}`");
    };
    let number = |s: &str| {
        s.trim()
            .parse::<i16>()
            .unwrap_or_else(|e| panic!("`{s}` in `{text}`: {e}"))
    };
    (number(min), number(max))
}
