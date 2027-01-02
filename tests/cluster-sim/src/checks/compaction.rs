//! The rules of compaction, one checker each. None is built yet, so [`super::check_all`] calls
//! none of them.
#![expect(unused_variables, reason = "the checkers are not built yet")]
use crate::history::{History, Violation};

/// After every `Submit`, each partition's entries, window records and `i/` records tile
/// [log start, high watermark) with no gap and no overlap.
pub fn entries_and_records_tile_each_log(history: &History) -> Vec<Violation> {
    unimplemented!("check that entries and records tile each log")
}

/// A closeout takes the files of one slow lane and one closed window whose data is all split, and
/// no file mixes windows or lanes.
pub fn closeouts_take_one_closed_slow_window(history: &History) -> Vec<Violation> {
    unimplemented!("check that closeouts take one closed slow window")
}

/// A byte of a fast partition is copied once and a byte of a slow partition at most twice.
pub fn bytes_are_copied_within_the_budget(history: &History) -> Vec<Violation> {
    unimplemented!("check that bytes are copied within the budget")
}

/// An index object is written once, under the name its job reserved, and a sealed lane-window never
/// changes.
pub fn sealed_windows_never_change(history: &History) -> Vec<Violation> {
    unimplemented!("check that sealed windows never change")
}

/// A lane file holds partitions of one retention class, as `la/` said when the split read it.
pub fn lane_files_hold_one_retention_class(history: &History) -> Vec<Violation> {
    unimplemented!("check that lane files hold one retention class")
}

/// A batch in a lane file is the producer's bytes but for the base offset, and that offset is the
/// one the commit assigned.
pub fn lane_batches_differ_only_in_base_offset(history: &History) -> Vec<Violation> {
    unimplemented!("check that lane batches differ only in base offset")
}

/// A fetch of any offset returns the same batches before the split, after it, after the closeout
/// and after the seal.
pub fn fetches_answer_the_same_in_every_state(history: &History) -> Vec<Violation> {
    unimplemented!("check that fetches answer the same in every state")
}

/// An object is deleted only after the commit that replaced it and the read grace, and a lane file
/// only once every partition in it has let go of its window.
pub fn lane_objects_are_deleted_only_when_dead(history: &History) -> Vec<Violation> {
    unimplemented!("check that lane objects are deleted only when dead")
}

/// S3 is never listed, and uncommitted outputs and multipart uploads are removed by recorded name
/// and upload id.
pub fn s3_is_never_listed_and_leftovers_are_removed(history: &History) -> Vec<Violation> {
    unimplemented!("check that s3 is never listed and leftovers are removed")
}

/// No byte crosses zones, except the data of a client that names no zone.
pub fn no_byte_crosses_zones(history: &History) -> Vec<Violation> {
    unimplemented!("check that no byte crosses zones")
}

/// Compaction stays under 25% of each broker's NIC in each direction.
pub fn compaction_stays_under_its_cap(history: &History) -> Vec<Violation> {
    unimplemented!("check that compaction stays under its cap")
}

/// A level-0 file that cannot be read stops the watermark for at most three attempts, and the
/// offsets stay gapless.
pub fn unreadable_files_do_not_stop_the_watermark(history: &History) -> Vec<Violation> {
    unimplemented!("check that unreadable files do not stop the watermark")
}
