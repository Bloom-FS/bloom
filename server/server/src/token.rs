//! `bloom-server token`: the access-token tools of a deployment, run offline on the host that keeps the signing key.
//! `init` writes a key pair (signing.pk8, keys) and an admin token; `token mint` signs the other tokens with that key,
//! `token keygen` makes more key pairs (key rotation), `token show` reads what a token allows and, given the server's
//! public keys, whether the server accepts it. The running server only verifies (auth.rs).
use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::{auth, init};

pub const USAGE: &str =
    "bloom-server token: make and read bloom access tokens, offline, on the host that keeps the signing key

usage:
  bloom-server token mint --key KEY.pk8 --kid KID --sub NAME --volume A,B [--mode rw|ro] [--ttl 24h] [--admin]
        prints a new token for the user or machine NAME, on volumes A and B ('*': every volume), read-write (rw, the
        default) or read-only (ro), valid for --ttl (units s|m|h|d). --admin adds the administration right on those
        volumes (quota set, delete-volume) and needs rw. `bloom-server init` wrote KEY (signing.pk8) and KID (k1).
        [--iat-offset-s N] starts the validity N seconds from now (clock-skew tests).
  bloom-server token keygen --kid KID --out KEY.pk8 [--pub PUB.line]
        a new Ed25519 key pair: the private key goes to KEY.pk8 (mode 0600), its public key line to PUB.line, or to
        the output without --pub. The server accepts the new key once the line is in its public keys file (`keys`).
  bloom-server token show TOKEN|FILE [--pubkeys KEYS]
        prints what a token allows; with the server's public keys file, also whether the server accepts it, or why not

No file is overwritten. Exit status: 0 done, 1 failed (a file to read or write, a key), 2 wrong command line.";

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// A wrong command line: exit 2, with the usage.
    Usage(String),
    /// A file could not be read or written, a key is not a key: exit 1.
    Failed(String),
}

/// What `bloom-server token ARGS` prints, or why it fails.
pub fn run(a: &[String]) -> Result<String, Error> {
    if a.iter().any(|x| x == "-h" || x == "--help") {
        return Ok(format!("{USAGE}\n"));
    }
    match a.first().map(String::as_str) {
        Some("mint") => mint(&a[1..]),
        Some("keygen") => keygen(&a[1..]),
        Some("show") => show(&a[1..]),
        None | Some("help") => Ok(format!("{USAGE}\n")),
        Some(x) => Err(Error::Usage(format!("unknown command {x:?}: mint, keygen or show"))),
    }
}

/// `--name value` (or `--name=value`) and `--flag` options, and the other words. An unknown or repeated option is an
/// error: a mistyped option must not mint a token other than the one asked for.
struct Args {
    vals: HashMap<&'static str, String>,
    flags: HashSet<&'static str>,
    words: Vec<String>,
}
fn parse(a: &[String], with_value: &[&'static str], flags: &[&'static str]) -> Result<Args, Error> {
    let mut r = Args {
        vals: HashMap::new(),
        flags: HashSet::new(),
        words: Vec::new(),
    };
    let mut it = a.iter();
    while let Some(x) = it.next() {
        if !x.starts_with("--") {
            r.words.push(x.clone());
            continue;
        }
        let (name, inline) = match x.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (x.as_str(), None),
        };
        if let Some(&n) = with_value.iter().find(|n| **n == name) {
            let v = match inline {
                Some(v) => v,
                None => it.next().filter(|v| !v.starts_with("--")).cloned().unwrap_or_default(),
            };
            if v.is_empty() {
                return Err(Error::Usage(format!("{n} needs a value")));
            }
            if r.vals.insert(n, v).is_some() {
                return Err(Error::Usage(format!("{n} is given twice")));
            }
        } else if let Some(&n) = flags.iter().find(|n| **n == name) {
            if inline.is_some() {
                return Err(Error::Usage(format!("{n} takes no value")));
            }
            if !r.flags.insert(n) {
                return Err(Error::Usage(format!("{n} is given twice")));
            }
        } else {
            return Err(Error::Usage(format!("unknown option {name}")));
        }
    }
    Ok(r)
}
impl Args {
    fn need(&self, n: &str) -> Result<&str, Error> {
        self.get(n).ok_or_else(|| Error::Usage(format!("missing {n}")))
    }
    fn get(&self, n: &str) -> Option<&str> {
        self.vals.get(n).map(String::as_str)
    }
    fn no_words(&self) -> Result<(), Error> {
        match self.words.first() {
            Some(w) => Err(Error::Usage(format!("unexpected argument {w:?}"))),
            None => Ok(()),
        }
    }
}

fn mint(a: &[String]) -> Result<String, Error> {
    let o = parse(
        a,
        &[
            "--key",
            "--kid",
            "--sub",
            "--volume",
            "--mode",
            "--ttl",
            "--iat-offset-s",
        ],
        &["--admin"],
    )?;
    o.no_words()?;
    let (key, kid, sub) = (o.need("--key")?, o.need("--kid")?, o.need("--sub")?);
    // the server finds the key by this id in its public keys file, whose lines are `kid key` (auth::KeySet::parse)
    if kid.chars().any(|c| c.is_whitespace() || c == ':') {
        return Err(Error::Usage(format!("bad --kid {kid:?}: no spaces and no ':'")));
    }
    let vols: Vec<String> = o.need("--volume")?.split(',').map(|v| v.trim().to_string()).collect();
    if vols.iter().any(String::is_empty) {
        return Err(Error::Usage(
            "--volume: a volume name is empty (A,B: names separated by commas)".into(),
        ));
    }
    let mode = o.get("--mode").unwrap_or("rw");
    let admin = o.flags.contains("--admin");
    if admin && mode != "rw" {
        return Err(Error::Usage(
            "--admin needs --mode rw (the server ignores it on a read-only token)".into(),
        ));
    }
    let ttl = init::ttl_s(o.get("--ttl").unwrap_or("24h")).map_err(Error::Usage)?;
    let offset: i64 = match o.get("--iat-offset-s") {
        None => 0,
        Some(s) => s
            .parse()
            .map_err(|_| Error::Usage(format!("bad --iat-offset-s {s:?}: a whole number of seconds")))?,
    };
    let too_far = || Error::Usage("--ttl or --iat-offset-s is too large".into());
    let iat = init::now_s().checked_add(offset).ok_or_else(too_far)?;
    let exp = iat.checked_add(ttl).ok_or_else(too_far)?;
    let claims = auth::Claims {
        v: 2,
        kid: kid.into(),
        sub: sub.into(),
        vols,
        mode: mode.into(),
        iat,
        exp,
        admin,
    };
    // the server's own checks (verify): never print a token it refuses whatever the key
    if let Some(why) = auth::claims_problem(&claims) {
        return Err(Error::Usage(why.into()));
    }
    let pk8 = std::fs::read(key).map_err(|e| Error::Failed(format!("cannot read the signing key {key}: {e}")))?;
    let token = auth::mint(&pk8, &claims)
        .map_err(|e| Error::Failed(format!("{key} is not an Ed25519 private key (PKCS#8): {e}")))?;
    Ok(format!("{token}\n"))
}

fn keygen(a: &[String]) -> Result<String, Error> {
    let o = parse(a, &["--kid", "--out", "--pub"], &[])?;
    o.no_words()?;
    let (kid, out) = (o.need("--kid")?, o.need("--out")?);
    if kid.is_empty()
        || kid.len() > 32
        || !kid
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(Error::Usage(format!("bad --kid {kid:?}: 1 to 32 of A-Z a-z 0-9 . _ -")));
    }
    let publ = o.get("--pub");
    if publ == Some(out) {
        return Err(Error::Usage("--out and --pub must be different files".into()));
    }
    // both checked before anything is written: no private key without its public line
    for p in std::iter::once(out).chain(publ) {
        if Path::new(p).symlink_metadata().is_ok() {
            return Err(Error::Failed(format!("{p} exists: not overwritten")));
        }
    }
    let (sk, pk) = auth::keygen().map_err(|e| Error::Failed(format!("cannot make a key pair: {e}")))?;
    let line = auth::pub_line(kid, &pk);
    init::write_file(Path::new(out), &sk, 0o600, false).map_err(Error::Failed)?;
    match publ {
        Some(p) => {
            init::write_file(Path::new(p), format!("{line}\n").as_bytes(), 0o644, false).map_err(Error::Failed)?;
            Ok(format!(
                "wrote {out} (private key, mode 0600) and {p} (public key line, kid {kid})\n"
            ))
        }
        None => Ok(format!("{line}\n")),
    }
}

/// `2026-12-14 09:30:00`, UTC.
fn when(t: i64) -> String {
    let s = t.rem_euclid(86_400);
    format!(
        "{} {:02}:{:02}:{:02}",
        init::ymd(init::civil(t)),
        s / 3600,
        s % 3600 / 60,
        s % 60
    )
}

fn show(a: &[String]) -> Result<String, Error> {
    let o = parse(a, &["--pubkeys"], &[])?;
    let [t] = o.words.as_slice() else {
        return Err(Error::Usage("show takes one TOKEN or token FILE".into()));
    };
    let token = if t.starts_with("bloom2.") {
        t.clone()
    } else {
        std::fs::read_to_string(t)
            .map(|s| s.trim().to_string())
            .map_err(|e| Error::Failed(format!("{t} is neither a token (bloom2.…) nor a readable file: {e}")))?
    };
    let c = auth::decode_claims(&token).map_err(|e| Error::Failed(format!("not a signed bloom token: {}", e.why())))?;
    let now = init::now_s();
    let json = serde_json::to_string_pretty(&c).map_err(|e| Error::Failed(format!("cannot print the claims: {e}")))?;
    let mut s = format!(
        "{json}\nvalid from {} until {} UTC (now {})\n",
        when(c.iat),
        when(c.exp),
        when(now)
    );
    if let Some(p) = o.get("--pubkeys") {
        let text = std::fs::read_to_string(p).map_err(|e| Error::Failed(format!("cannot read {p}: {e}")))?;
        let keys = auth::KeySet::parse(&text).map_err(|e| Error::Failed(format!("{p}: {e}")))?;
        s += &match auth::verify(&token, &keys, now) {
            Ok(_) => format!("ACCEPTED by a server with the public keys in {p}\n"),
            Err(e) => format!("REFUSED by a server with the public keys in {p}: {}\n", e.why()),
        };
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn args(v: &str) -> Vec<String> {
        v.split_whitespace().map(str::to_string).collect()
    }
    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bloom-token-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }
    /// a key pair in `d`: (private key, public key line file)
    fn pair(d: &Path, kid: &str) -> (String, String) {
        let (k, p) = (d.join(format!("{kid}.pk8")), d.join(format!("{kid}.pub")));
        let (k, p) = (k.display().to_string(), p.display().to_string());
        let out = run(&args(&format!("keygen --kid {kid} --out {k} --pub {p}"))).unwrap();
        assert!(out.starts_with("wrote "), "{out}");
        (k, p)
    }
    fn usage_err(v: &str) -> String {
        match run(&args(v)) {
            Err(Error::Usage(e)) => e,
            r => panic!("{v}: expected a usage error, got {r:?}"),
        }
    }

    #[test]
    fn a_minted_token_carries_what_was_asked_and_the_server_accepts_it() {
        let d = dir("roundtrip");
        let (key, publ) = pair(&d, "k7");
        assert_eq!(std::fs::metadata(&key).unwrap().permissions().mode() & 0o777, 0o600);
        let tok = run(&args(&format!(
            "mint --key {key} --kid k7 --sub alice --volume team-a,team-b --mode ro --ttl 2h"
        )))
        .unwrap();
        let tok = tok.trim();
        let keys = auth::KeySet::parse(&std::fs::read_to_string(&publ).unwrap()).unwrap();
        let c = auth::verify(tok, &keys, init::now_s()).unwrap();
        assert_eq!(c.sub, "alice");
        assert_eq!(c.vols, ["team-a", "team-b"]);
        assert_eq!((c.mode.as_str(), c.admin, c.exp - c.iat), ("ro", false, 7200));

        // show reads it back from the token and from a token file, and checks it against public keys
        let shown = run(&args(&format!("show {tok} --pubkeys {publ}"))).unwrap();
        assert!(
            shown.contains("\"sub\": \"alice\"") && shown.contains("ACCEPTED"),
            "{shown}"
        );
        let file = d.join("alice.token");
        std::fs::write(&file, format!("{tok}\n")).unwrap();
        let shown = run(&args(&format!("show {}", file.display()))).unwrap();
        assert!(shown.contains("team-b") && shown.contains("valid from ") && !shown.contains("ACCEPTED"));
        let (_, other) = pair(&d, "k8");
        let shown = run(&args(&format!("show {tok} --pubkeys {other}"))).unwrap();
        assert!(shown.contains("REFUSED"), "a key the server does not have: {shown}");
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn an_admin_token_is_rw_for_24_hours_by_default_and_a_future_one_is_not_yet_valid() {
        let d = dir("defaults");
        let (key, publ) = pair(&d, "k1");
        let keys = auth::KeySet::parse(&std::fs::read_to_string(&publ).unwrap()).unwrap();
        let tok = run(&args(&format!(
            "mint --key={key} --kid=k1 --sub=ops --volume=* --admin"
        )))
        .unwrap();
        let c = auth::verify(tok.trim(), &keys, init::now_s()).unwrap();
        assert_eq!(
            (c.vols, c.mode.as_str(), c.admin, c.exp - c.iat),
            (vec!["*".to_string()], "rw", true, 86_400)
        );
        let tok = run(&args(&format!(
            "mint --key {key} --kid k1 --sub ops --volume v --iat-offset-s 3600"
        )))
        .unwrap();
        assert_eq!(
            auth::verify(tok.trim(), &keys, init::now_s()).map(|_| ()),
            Err(auth::AuthError::NotYetValid)
        );
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn a_wrong_command_line_mints_nothing_and_says_why() {
        let ok = "mint --key /nonexistent/k.pk8 --kid k1 --sub a --volume v";
        for (extra, why) in [
            ("--mode ro --admin", "--admin needs --mode rw"),
            ("--mode rx", "rw or ro"),
            ("--ttl 0d", "--ttl"),
            ("--ttl 5", "--ttl"),
            ("--volumes w", "unknown option --volumes"),
            ("--sub b", "--sub is given twice"),
            ("--admin --admin", "--admin is given twice"),
            ("--admin=yes", "takes no value"),
            ("word", "unexpected argument"),
            ("--iat-offset-s soon", "--iat-offset-s"),
        ] {
            let e = usage_err(&format!("{ok} {extra}"));
            assert!(e.contains(why), "{extra}: {e}");
        }
        assert!(usage_err("mint --kid k1 --sub a --volume v").contains("missing --key"));
        assert!(usage_err("mint --key k --kid k1 --volume v").contains("missing --sub"));
        assert!(usage_err("mint --key k --kid k1 --sub a --volume").contains("--volume needs a value"));
        assert!(usage_err("mint --key k --kid k1 --sub a --volume a,,b").contains("empty"));
        assert!(usage_err("mint --key k --kid=k:1 --sub a --volume v").contains("--kid"));
        assert!(usage_err("mint --key k --kid k1 --sub a/b --volume v").contains("--sub"));
        let many: Vec<String> = (0..65).map(|i| format!("v{i}")).collect();
        assert!(usage_err(&format!("mint --key k --kid k1 --sub a --volume {}", many.join(","))).contains("1 to 64"));
        assert!(usage_err("mintt").contains("unknown command"));
        // a right command line with a key that cannot be read fails without printing a token
        assert!(matches!(run(&args(ok)), Err(Error::Failed(e)) if e.contains("cannot read the signing key")));
    }

    #[test]
    fn keygen_never_overwrites_a_key() {
        let d = dir("keygen");
        let (key, publ) = pair(&d, "k1");
        let before = std::fs::read(&key).unwrap();
        let again = run(&args(&format!("keygen --kid k2 --out {key}")));
        assert!(matches!(again, Err(Error::Failed(e)) if e.contains("exists")));
        let fresh = d.join("new.pk8").display().to_string();
        let again = run(&args(&format!("keygen --kid k2 --out {fresh} --pub {publ}")));
        assert!(matches!(again, Err(Error::Failed(e)) if e.contains("exists")));
        assert!(!Path::new(&fresh).exists(), "no private key without its public line");
        assert_eq!(std::fs::read(&key).unwrap(), before);
        assert!(usage_err("keygen --kid k/1 --out x").contains("--kid"));
        assert!(usage_err("keygen --kid k1 --out x --pub x").contains("different"));
        // without --pub the public key line is the output
        let line = run(&args(&format!("keygen --kid k3 --out {}", d.join("k3.pk8").display()))).unwrap();
        assert!(auth::KeySet::parse(&line).is_ok() && line.starts_with("k3 "), "{line}");
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn show_refuses_what_is_not_a_signed_token_and_help_prints_the_usage() {
        assert!(
            matches!(run(&args("show bloom2.x.y")), Err(Error::Failed(e)) if e.contains("not a signed bloom token"))
        );
        assert!(matches!(run(&args("show /nonexistent/t")), Err(Error::Failed(e)) if e.contains("neither a token")));
        assert!(usage_err("show").contains("one TOKEN"));
        for h in ["", "help", "--help", "mint --help"] {
            assert!(
                run(&args(h)).unwrap().contains("bloom-server token mint --key"),
                "{h:?}"
            );
        }
        assert_eq!(when(0), "1970-01-01 00:00:00");
        assert_eq!(when(1_765_708_200), "2025-12-14 10:30:00");
    }
}
