// proto/bloom_fs.proto in this crate is a symlink to the shared ../../proto/bloom_fs.proto at the root of the repository
// (one source of truth for the server, the client and the oracles); `cargo package` stores its content, so the published crate builds alone.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/bloom_fs.proto");
    tonic_build::configure().compile_protos(&["proto/bloom_fs.proto"], &["proto"])?;
    Ok(())
}
