fn main() {
    // Build scripts run on the host: `cfg!(target_os)` would test the Mac, not the target. Cargo sets CARGO_CFG_TARGET_OS for the target.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-lib=framework=DiskArbitration");
    }
}
