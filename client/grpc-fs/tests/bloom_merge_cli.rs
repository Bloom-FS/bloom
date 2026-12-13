//! `bloom merge` argument handling that must hold BEFORE any connection (a dead endpoint is used on purpose): unknown flags, a bad `--lines=` value and a flag in the place of the source or target are usage errors (exit 64), and a plain merge still tries to connect
//! (`--lines` itself is exercised against the fake server in tests/batch.rs).
// test code: clippy.toml's allow-unwrap-in-tests only covers #[test] fns and cfg(test) modules
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]
use std::process::Command;
fn run(extra: &[&str]) -> (i32, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_bloom"))
        .args([
            "https://127.0.0.1:1",
            "/nonexistent/ca.pem",
            "/nonexistent/token",
            "vol",
            "merge",
            "src",
            "dst",
        ])
        .args(extra)
        .output()
        .expect("run bloom");
    (
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stderr).to_string() + &String::from_utf8_lossy(&o.stdout),
    )
}
#[test]
fn an_unknown_merge_argument_is_a_usage_error() {
    let (rc, out) = run(&["--line"]);
    assert_eq!(rc, 64, "{out}");
    assert!(out.contains("unknown argument '--line'"), "{out}");
}
#[test]
fn lines_union_is_accepted_and_other_lines_values_are_not() {
    let (rc, _) = run(&["--lines=union"]);
    assert_ne!(rc, 64);
    let (rc, out) = run(&["--lines=3way"]);
    assert_eq!(rc, 64, "{out}");
}
#[test]
fn a_flag_in_the_place_of_source_or_target_is_a_usage_error() {
    for args in [["merge", "main", "--lines=bogus"], ["merge", "--lines", "dst"]] {
        let o = Command::new(env!("CARGO_BIN_EXE_bloom"))
            .args([
                "https://127.0.0.1:1",
                "/nonexistent/ca.pem",
                "/nonexistent/token",
                "vol",
            ])
            .args(args)
            .output()
            .unwrap();
        assert_eq!(o.status.code(), Some(64), "{}", String::from_utf8_lossy(&o.stderr));
    }
}
#[test]
fn plain_merge_still_tries_to_connect() {
    let (rc, out) = run(&[]);
    assert_ne!(rc, 64, "plain merge must not be a usage error: {out}");
}
