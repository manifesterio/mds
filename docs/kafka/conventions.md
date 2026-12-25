# Conventions for the kafka, bin and tests/e2e crates

## Tests

- Keep one integration-test binary per crate: `tests/it/main.rs` declares each file with
  `pub mod <file>;`. Put one feature in one file.
- Add a test that fails, naming the file, when a file in `tests/it` is not declared.
- Put unit tests in `#[cfg(test)] mod tests` at the end of the file. Past about 300 lines, move
  them to `<module>/tests.rs`.
- Share test helpers in `tests/it/common/mod.rs`.

## Modules

- Name a module `foo.rs` beside a `foo/` folder. Never use `foo/mod.rs`, except
  `tests/.../common/mod.rs`.
- Make a function with a receiver a method.
- Give each file one cohesive unit.
- `deslop-please --allow tools/deslop.allow`, run from the repository root, lists the structure
  findings still to fix: modules or types that use each other in a circle, folders with more than
  15 entries, long files, and fields reached from outside their type. A change should not add one.
  A finding we decide to keep goes in `tools/deslop.allow` with its reason. The tool is not part of
  `make check`.

## Testable design

- Write no function, parameter or constructor that only tests use.
- Test through the path production calls.
- Make a dependency a parameter only when production varies it.
- Return a value a test needs instead of only logging it.

## Time

- Code that waits reads `tokio::time`.
- A test that involves a wait uses `#[tokio::test(start_paused = true)]`.

## Globals

- Check a global, such as the log subscriber, through its real output in a test binary of its own.

## Test helpers

- Mark a helper that panics on behalf of a test with `#[track_caller]`, and have its message say
  what failed: expected against actual. (`#[track_caller]` does nothing on an `async fn`: return
  the value from the async part and panic in a plain function.)
- Match a pattern with `let ... else { panic!(...) }`. Do not write `assert!(matches!(..))`, and
  do not use `assert_matches!` before Rust 1.96.
