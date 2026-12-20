// proto/bloom_fs.proto in this crate is a symlink to the shared ../../proto/bloom_fs.proto at the root of the repository
// (one source of truth for the server, the client and the oracles); `cargo package` stores its content, so the published crate builds alone.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let p = "proto/bloom_fs.proto";
    println!("cargo:rerun-if-changed={p}");
    println!("cargo::rustc-check-cfg=cfg(fuse_t)");
    tonic_build::configure()
        .build_server(true)
        .compile_protos(&[p], &["proto"])?;
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        // the macOS mount backend, chosen at build time: fuse-t (libfuse 2.9 API, NFS, default) served by fuset.rs,
        // or macFUSE 5 (libfuse 3 API, FSKit) served by macfuse.rs
        println!("cargo:rerun-if-env-changed=BLOOM_MACOS_FUSE");
        println!("cargo:rustc-link-search=native=/usr/local/lib");
        match std::env::var("BLOOM_MACOS_FUSE").as_deref() {
            Ok("macfuse") => {}
            Ok("fuse-t") | Err(_) => {
                // libfuse-t's install name is @rpath: the binaries need the directory it is installed in
                println!("cargo:rustc-cfg=fuse_t");
                println!("cargo:rustc-link-arg-bins=-Wl,-rpath,/usr/local/lib");
            }
            Ok(other) => return Err(format!("BLOOM_MACOS_FUSE={other}: expected fuse-t or macfuse").into()),
        }
    }
    Ok(())
}
