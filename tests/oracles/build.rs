fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/bloom_fs.proto");
    tonic_build::configure()
        .build_server(false)
        .compile_protos(&["../../proto/bloom_fs.proto"], &["../../proto"])?;
    Ok(())
}
