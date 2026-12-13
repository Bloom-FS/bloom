//! `bloom help`, `bloom help COMMAND`, `bloom [VOLUME] COMMAND --help`: printed without any server or config file, exit 0; an unknown command is a usage error (exit 64) that points to `bloom help`.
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
fn run(args: &[&str]) -> (i32, String, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_bloom"))
        .args(args)
        .env_remove("BLOOM_URL")
        .env_remove("BLOOM_CA")
        .env_remove("BLOOM_TOKEN_FILE")
        .env("BLOOM_CONFIG", "/nonexistent/bloom-config")
        .output()
        .expect("run bloom");
    (
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}
#[test]
fn help_needs_no_server_and_exits_0() {
    for args in [&["help"][..], &["--help"], &["-h"]] {
        let (rc, out, err) = run(args);
        assert_eq!(rc, 0, "{args:?}: {err}");
        assert!(
            out.contains("Branches and commits:") && out.contains("  merge "),
            "{out}"
        );
    }
    let (rc, merge, err) = run(&["help", "merge"]);
    assert_eq!(rc, 0, "{err}");
    assert!(merge.starts_with("usage: bloom VOLUME merge SOURCE TARGET"), "{merge}");
    for args in [
        &["merge", "--help"][..],
        &["demo", "merge", "--help"],
        &[
            "https://127.0.0.1:1",
            "/nonexistent/ca.pem",
            "/nonexistent/token",
            "demo",
            "merge",
            "--help",
        ],
    ] {
        assert_eq!(run(args), (0, merge.clone(), String::new()), "{args:?}");
    }
}
#[test]
fn unknown_commands_and_missing_arguments_are_usage_errors() {
    for args in [
        &["help", "frobnicate"][..],
        &["demo", "frobnicate"],
        &[
            "https://127.0.0.1:1",
            "/nonexistent/ca.pem",
            "/nonexistent/token",
            "demo",
            "frobnicate",
        ],
    ] {
        let (rc, _, err) = run(args);
        assert_eq!(rc, 64, "{args:?}: {err}");
        assert!(
            err.contains("unknown command 'frobnicate'") && err.contains("bloom help"),
            "{err}"
        );
    }
    let (rc, _, err) = run(&[
        "https://127.0.0.1:1",
        "/nonexistent/ca.pem",
        "/nonexistent/token",
        "demo",
        "mount",
    ]);
    assert_eq!(rc, 64);
    assert!(err.contains("usage: bloom VOLUME mount DIR"), "{err}");
    let (rc, _, err) = run(&[]);
    assert_eq!(rc, 64);
    assert!(err.contains("bloom help"), "{err}");
}
