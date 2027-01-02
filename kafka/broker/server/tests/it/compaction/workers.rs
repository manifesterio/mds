//! The workers: a split, a closeout and a seal, the files they cannot read, the jobs that fail,
//! and their share of the NIC.
pub mod closeout;
pub mod failing;
pub mod one_read;
pub mod seal;
pub mod split;
pub mod throttle;
pub mod unread;
