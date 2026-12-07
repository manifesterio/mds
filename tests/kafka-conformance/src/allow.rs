//! The two name lists of the suite: `manifester.allow`, the cases `manifester` must pass, and
//! `reference.pass`, the cases that pass on Kafka 3.9.1.
//!
//! A list has one case name per line, sorted, with no repeats. Everything from a `#` to the end
//! of a line is a comment, and blank lines are skipped.

use std::{fs, path::PathBuf};

/// Reads the names in `text`.
///
/// # Errors
///
/// Fails when the names are not in strictly ascending order.
pub fn parse(text: &str) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let name = line.split('#').next().unwrap_or_default().trim();
        if name.is_empty() {
            continue;
        }
        if let Some(previous) = names.last()
            && previous.as_str() >= name
        {
            return Err(format!(
                "line {}: `{name}` does not come after `{previous}`; names must be sorted and unique",
                index + 1
            ));
        }
        names.push(name.to_owned());
    }
    Ok(names)
}

fn path(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(file)
}

/// The names in `manifester.allow`.
///
/// # Errors
///
/// Fails when the file cannot be read or is not sorted.
pub fn manifester() -> Result<Vec<String>, String> {
    load("manifester.allow")
}

/// The names in `reference.pass`; empty while the file does not exist.
///
/// # Errors
///
/// Fails when the file cannot be read or is not sorted.
pub fn reference() -> Result<Vec<String>, String> {
    load("reference.pass")
}

fn load(file: &str) -> Result<Vec<String>, String> {
    let text = match fs::read_to_string(path(file)) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && file == "reference.pass" => {
            return Ok(Vec::new());
        }
        Err(e) => return Err(format!("{file}: {e}")),
    };
    parse(&text).map_err(|e| format!("{file}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn comments_and_blank_lines_are_skipped() {
        let names = parse("# header\n\nfetch::a # why\nfetch::b\n").expect("a valid list");
        assert_eq!(names, ["fetch::a", "fetch::b"]);
    }

    #[test]
    fn an_unsorted_list_is_refused_with_the_line() {
        let Err(message) = parse("fetch::b\nfetch::a\n") else {
            panic!("expected an error for an unsorted list");
        };
        assert!(
            message.contains("line 2"),
            "expected the line number in {message}"
        );
    }

    #[test]
    fn a_repeated_name_is_refused() {
        assert!(
            parse("fetch::a\nfetch::a\n").is_err(),
            "expected an error for a repeated name"
        );
    }
}
