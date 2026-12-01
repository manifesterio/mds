//! Compiles the `.proto` with `protox`, a protobuf compiler written in Rust, so the build needs
//! no `protoc` binary, and hands the descriptors to tonic's code generator.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto = "proto/mds/kafka/controller/v1/controller.proto";
    println!("cargo:rerun-if-changed={proto}");
    let descriptors = protox::compile([proto], ["proto"])?;
    tonic_prost_build::configure().compile_fds(descriptors)?;
    Ok(())
}
