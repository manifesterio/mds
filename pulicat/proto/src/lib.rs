//! The `pulicat.v1` wire protocol: the generated protobuf and gRPC types, and an in-process
//! transport that carries real gRPC between two parts of one process.
#![forbid(unsafe_code)]

pub mod in_process;

/// Generated protobuf and gRPC types for `pulicat.v1`.
pub mod v1 {
    #![allow(
        clippy::all,
        clippy::pedantic,
        missing_docs,
        missing_debug_implementations
    )]

    tonic::include_proto!("pulicat.v1");
}
