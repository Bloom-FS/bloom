// proto/bloom_fs.proto in this crate is a symlink to the shared ../../proto/bloom_fs.proto at the root of the repository
// (one source of truth for the server, the client and the oracles); `cargo package` stores its content, so the published crate builds alone.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let p = "proto/bloom_fs.proto";
    println!("cargo:rerun-if-changed={p}");
    tonic_build::configure()
        .build_server(true)
        .compile_protos(&[p], &["proto"])?;
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        // the mount backend is fuset.rs over libfuse-t (brew install fuse-t), in /usr/local/lib; its install name is
        // @rpath, so the binaries need the directory it is installed in
        println!("cargo:rustc-link-search=native=/usr/local/lib");
        println!("cargo:rustc-link-arg-bins=-Wl,-rpath,/usr/local/lib");
    }
    Ok(())
}
