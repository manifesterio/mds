use libtest_mimic::{Failed, Trial};
use mds_kafka_conformance::Case;

/// The checks on the case names and the two lists. They run on every target.
pub fn trials(
    files: &[(&'static str, Vec<Case>)],
    allowed: &[String],
    passing: &[String],
) -> Vec<Trial> {
    let names: Vec<&'static str> = files
        .iter()
        .flat_map(|(_, cases)| cases.iter().map(|c| c.name))
        .collect();
    let misnamed: Vec<&str> = files
        .iter()
        .flat_map(|(file, cases)| cases.iter().map(move |c| (file, c.name)))
        .filter(|(file, name)| !name.starts_with(&format!("{file}::")))
        .map(|(_, name)| name)
        .collect();
    let mut repeated: Vec<&str> = names
        .iter()
        .copied()
        .filter(|n| names.iter().filter(|m| *m == n).count() > 1)
        .collect();
    repeated.dedup();
    let unknown: Vec<String> = allowed
        .iter()
        .filter(|a| !names.contains(&a.as_str()))
        .cloned()
        .collect();
    let unproven: Vec<String> = allowed
        .iter()
        .filter(|a| !passing.contains(a))
        .cloned()
        .collect();

    vec![
        check(
            "lists::case_names_are_unique_and_start_with_their_file",
            &[("misnamed", &misnamed), ("repeated", &repeated)],
        ),
        check(
            "lists::every_allowed_name_has_a_case",
            &[(
                "allowed names without a case",
                &unknown.iter().map(String::as_str).collect::<Vec<_>>(),
            )],
        ),
        check(
            "lists::every_allowed_name_passes_on_the_reference",
            &[(
                "allowed names missing from reference.pass",
                &unproven.iter().map(String::as_str).collect::<Vec<_>>(),
            )],
        ),
    ]
}

fn check(name: &str, problems: &[(&str, &[&str])]) -> Trial {
    let message: Vec<String> = problems
        .iter()
        .filter(|(_, list)| !list.is_empty())
        .map(|(what, list)| format!("{what}: {list:?}"))
        .collect();
    Trial::test(name, move || {
        if message.is_empty() {
            Ok(())
        } else {
            Err(Failed::from(message.join("\n")))
        }
    })
}
