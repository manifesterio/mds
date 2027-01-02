//! What leaves a cluster: the rows that retention lets go, the lane-windows that no partition
//! holds, the dead objects, the file records that are split, and the level-0 files.
pub mod collect;
pub mod gc;
pub mod lane_step;
pub mod records;
pub mod retention;
