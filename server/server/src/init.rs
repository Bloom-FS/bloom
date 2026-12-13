//! `bloom-server init [DIR] [--san NAME]... [--dsn DSN] [--listen ADDR] [--ttl 30d] [--force]`: a ready-to-run setup in DIR
//! (default `./bloom-server`): a small CA, a server certificate it signs (names: bloom-server, localhost, 127.0.0.1, the host name, every --san),
//! a token signing key and its public key line, an operator token, and a commented `bloom.toml` that works as is.
//! Nothing is overwritten unless --force; private files are created with mode 0600.
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use crate::auth;

pub const USAGE: &str =
    "usage: bloom-server init [DIR] [--san NAME]... [--dsn DSN] [--listen ADDR] [--ttl 30d] [--force]
  DIR            where to write (default ./bloom-server; created if missing)
  --san NAME     another name or IP address for the server certificate (repeatable); it always holds
                 bloom-server (the name clients verify), localhost, 127.0.0.1 and this machine's host name
  --dsn DSN      PostgreSQL of this server (default host=127.0.0.1 port=5432 user=postgres dbname=postgres)
  --listen ADDR  gRPC address (default 0.0.0.0:8443)
  --ttl T        validity of the admin token, units s|m|h|d (default 30d)
  --force        overwrite existing files";

const DEFAULT_DSN: &str = "host=127.0.0.1 port=5432 user=postgres dbname=postgres";
/// The name every client verifies the server certificate against (client: `domain_name(\"bloom-server\")`).
const TLS_NAME: &str = "bloom-server";
const KID: &str = "k1";
const CA_YEARS: i32 = 10;
const CERT_YEARS: i32 = 5;

#[derive(Debug, PartialEq, Eq)]
pub struct Opts {
    pub dir: PathBuf,
    pub sans: Vec<String>,
    pub dsn: Option<String>,
    pub listen: String,
    pub ttl: String,
    pub force: bool,
}

/// `args` = what follows `init`. `Ok(None)` = help was asked for.
pub fn parse(args: &[String]) -> Result<Option<Opts>, String> {
    let mut o = Opts {
        dir: PathBuf::from("bloom-server"),
        sans: vec![],
        dsn: None,
        listen: "0.0.0.0:8443".into(),
        ttl: "30d".into(),
        force: false,
    };
    let mut dir = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let (flag, inline) = match a.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f, Some(v.to_string())),
            _ => (a.as_str(), None),
        };
        let mut val = || {
            inline
                .clone()
                .or_else(|| it.next().cloned())
                .ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag {
            "-h" | "--help" => return Ok(None),
            "--san" => {
                let v = val()?;
                if v.trim().is_empty() {
                    return Err("--san needs a name".into());
                }
                o.sans.push(v.trim().to_string());
            }
            "--dsn" => o.dsn = Some(val()?),
            "--listen" => o.listen = val()?,
            "--ttl" => o.ttl = val()?,
            "--force" if inline.is_none() => o.force = true,
            f if f.starts_with('-') => return Err(format!("unknown option {a}")),
            _ if dir.is_none() => dir = Some(PathBuf::from(a)),
            _ => {
                return Err(format!(
                    "unexpected argument {a} (DIR is already {})",
                    dir.as_ref()
                        .map_or(String::new(), |d: &PathBuf| d.display().to_string())
                ));
            }
        }
    }
    if let Some(d) = dir {
        o.dir = d;
    }
    Ok(Some(o))
}

/// `30d` -> seconds (units s|m|h|d, like bloom-mint), > 0.
fn ttl_s(s: &str) -> Result<i64, String> {
    let bad = || format!("bad --ttl {s:?}: a positive number and a unit s|m|h|d (30d, 12h)");
    let unit = s.chars().last().ok_or_else(bad)?;
    let n: i64 = s[..s.len() - unit.len_utf8()].parse().map_err(|_| bad())?;
    let mul = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => return Err(bad()),
    };
    n.checked_mul(mul).filter(|v| *v > 0).ok_or_else(bad)
}

fn now_s() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// (year, month, day) of a time in seconds since the epoch (UTC; civil-from-days).
fn civil(s: i64) -> (i32, u8, u8) {
    let z = s.div_euclid(86_400) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    ((yoe + era * 400 + i64::from(m <= 2)) as i32, m as u8, d as u8)
}
fn ymd((y, m, d): (i32, u8, u8)) -> String {
    format!("{y:04}-{m:02}-{d:02}")
}

/// This machine's host name (Linux: the kernel's; else /etc/hostname, else $HOSTNAME).
fn hostname() -> Option<String> {
    ["/proc/sys/kernel/hostname", "/etc/hostname"]
        .iter()
        .find_map(|p| std::fs::read_to_string(p).ok())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty() && h.is_ascii() && !h.contains(char::is_whitespace))
}

/// A TOML basic string.
fn toml_str(s: &str) -> String {
    let mut o = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\t' => o.push_str("\\t"),
            c if c.is_control() => o.push_str(&format!("\\u{:04X}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

/// The `bloom.toml` written by init (every path relative to the file).
fn config_text(listen: &str, dsn: Option<&str>) -> String {
    let dsn_line = match dsn {
        Some(d) => format!("dsn = {}", toml_str(d)),
        None => format!(
            "# CHANGE THIS to your PostgreSQL (libpq key=value form; add password=... or use ~/.pgpass)\ndsn = {}",
            toml_str(DEFAULT_DSN)
        ),
    };
    format!(
        r#"# bloom-server configuration, written by `bloom-server init`. Start with:  bloom-server --config <this file>
# Every setting here is an environment variable (docs/OPERATIONS.md); a variable already set in the environment wins over this file.
# Relative paths are relative to the directory of this file. [env] sets any other variable, e.g. RUST_LOG = "info".

[server]
listen = {listen:<26} # gRPC (TLS)
metrics_listen = "127.0.0.1:9090"   # Prometheus /metrics
# default_volume = "vol-1"          # volume provisioned at start

[database]
# one server process = one PostgreSQL database (a tenant); its volumes are schemas of it
{dsn_line}

[tls]
cert = "tls.crt"   # signed by ca.pem; clients verify the name bloom-server
key = "tls.key"

[auth]
static_token = false     # signed tokens only (no shared static token)
public_keys = "keys"     # public keys that verify tokens (kid k1 = signing.pk8); re-read on SIGHUP

[object_store]
# file data of block volumes; "dir" keeps it on local disk and serves it on `listen` (clients upload and read there)
kind = "dir"
dir = "objects"
listen = "127.0.0.1:9099"
public_url = "http://127.0.0.1:9099"   # the URL CLIENTS reach `listen` at: change both for clients on other machines
# S3 or an S3-compatible store instead:
# kind = "s3"
# endpoint = "https://s3.eu-west-1.amazonaws.com"
# public_endpoint = "https://s3.example.com"   # only if clients reach the store at another URL
# bucket = "bloom-chunks"
# region = "eu-west-1"
# prefix = "chunks/"
# access_key_id = "..."
# secret_access_key = "..."
# path_style = true
# signature_version = 4

[volumes]
# "*" = every volume is a block volume (file data goes to the object store, PostgreSQL keeps metadata only; needed to mount).
# A list of volume id prefixes restricts it, e.g. ["blk-", "home-"].
block_prefixes = ["*"]
# default_quota_bytes = 10737418240   # quota of NEW volumes (default 2 GiB)

[features]
tags = true
branch_gc = true
xattr = true
"#,
        listen = toml_str(listen)
    )
}

/// A random positive serial number (16 bytes).
fn serial() -> Result<rcgen::SerialNumber, String> {
    let mut raw = [0u8; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw)
        .map_err(|_| "no randomness".to_string())?;
    raw[0] &= 0x7f;
    raw[0] |= 0x01;
    Ok(rcgen::SerialNumber::from_slice(&raw))
}

/// The names of the server certificate: bloom-server, localhost, 127.0.0.1, the host name, the --san values (deduplicated, in that order).
fn cert_names(host: Option<&str>, sans: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for n in [TLS_NAME, "localhost", "127.0.0.1"]
        .into_iter()
        .map(str::to_string)
        .chain(host.map(str::to_string))
        .chain(sans.iter().cloned())
    {
        if !names.iter().any(|x| x.eq_ignore_ascii_case(&n)) {
            names.push(n);
        }
    }
    names
}

struct Pki {
    ca_pem: String,
    ca_key: String,
    cert_pem: String,
    cert_key: String,
    ca_until: String,
    cert_until: String,
}

fn make_pki(names: &[String], host: Option<&str>, now: i64) -> Result<Pki, String> {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
    let e = |what: &str| {
        let what = what.to_string();
        move |err: rcgen::Error| format!("{what}: {err}")
    };
    let (y, m, d) = civil(now - 86_400); // valid from yesterday: a client whose clock is a little behind still accepts it
    let from = rcgen::date_time_ymd(y, m, d);
    let until = |years: i32| (y + years, m, d.min(28));
    let mut ca = CertificateParams::default();
    ca.distinguished_name = rcgen::DistinguishedName::new();
    ca.distinguished_name.push(
        DnType::CommonName,
        format!("bloom-server CA{}", host.map(|h| format!(" ({h})")).unwrap_or_default()),
    );
    ca.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    ca.not_before = from;
    let ca_until = until(CA_YEARS);
    ca.not_after = rcgen::date_time_ymd(ca_until.0, ca_until.1, ca_until.2);
    ca.serial_number = Some(serial()?);
    let ca_key = KeyPair::generate().map_err(e("CA key"))?;
    let ca_cert = ca.self_signed(&ca_key).map_err(e("CA certificate"))?;

    let mut srv = CertificateParams::new(names.to_vec()).map_err(e("server certificate names"))?;
    srv.distinguished_name = rcgen::DistinguishedName::new();
    srv.distinguished_name.push(DnType::CommonName, TLS_NAME);
    srv.is_ca = IsCa::ExplicitNoCa;
    srv.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    srv.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    srv.use_authority_key_identifier_extension = true;
    srv.not_before = from;
    let cert_until = until(CERT_YEARS);
    srv.not_after = rcgen::date_time_ymd(cert_until.0, cert_until.1, cert_until.2);
    srv.serial_number = Some(serial()?);
    let srv_key = KeyPair::generate().map_err(e("server key"))?;
    let ca_pem = ca_cert.pem();
    let issuer = Issuer::new(ca, &ca_key);
    let srv_cert = srv.signed_by(&srv_key, &issuer).map_err(e("server certificate"))?;
    Ok(Pki {
        ca_pem,
        ca_key: ca_key.serialize_pem(),
        cert_pem: srv_cert.pem(),
        cert_key: srv_key.serialize_pem(),
        ca_until: ymd(ca_until),
        cert_until: ymd(cert_until),
    })
}

/// Writes `data` to `path` with `mode`; an existing file is replaced only with `force` (removed first, so the mode applies to the new file).
fn write_file(path: &Path, data: &[u8], mode: u32, force: bool) -> Result<(), String> {
    if force && path.symlink_metadata().is_ok() {
        std::fs::remove_file(path).map_err(|e| format!("cannot replace {}: {e}", path.display()))?;
    }
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .map_err(|e| format!("cannot create {}: {e}", path.display()))?;
    f.write_all(data)
        .and_then(|()| f.sync_all())
        .map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// The host clients put in their URL: the listen IP when it is a specific address, else the first --san, else the host name, else 127.0.0.1.
fn url_host(listen: &std::net::SocketAddr, sans: &[String], host: Option<&str>) -> String {
    let h = if listen.ip().is_unspecified() {
        sans.first()
            .map(String::as_str)
            .or(host)
            .map_or_else(|| "127.0.0.1".to_string(), str::to_string)
    } else {
        listen.ip().to_string()
    };
    if h.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{h}]")
    } else {
        h
    }
}

/// Runs `init`: writes the files and returns the text to print (what was written and the next steps).
pub fn run(o: &Opts) -> Result<String, String> {
    let listen: std::net::SocketAddr = o
        .listen
        .parse()
        .map_err(|_| format!("--listen {:?} is not an address like 0.0.0.0:8443", o.listen))?;
    let ttl = ttl_s(&o.ttl)?;
    if let Some(d) = &o.dsn
        && d.trim().is_empty()
    {
        return Err("--dsn is empty".into());
    }
    std::fs::create_dir_all(&o.dir).map_err(|e| format!("cannot create {}: {e}", o.dir.display()))?;
    let dir = std::fs::canonicalize(&o.dir).map_err(|e| format!("{}: {e}", o.dir.display()))?;
    let dir_s = dir
        .to_str()
        .ok_or_else(|| format!("{}: not a UTF-8 path", dir.display()))?
        .to_string();
    let files = [
        "ca.pem",
        "ca.key",
        "tls.crt",
        "tls.key",
        "signing.pk8",
        "keys",
        "admin.token",
        "bloom.toml",
    ];
    if !o.force {
        let existing: Vec<&str> = files
            .iter()
            .copied()
            .filter(|f| dir.join(f).symlink_metadata().is_ok())
            .collect();
        if !existing.is_empty() {
            return Err(format!(
                "{dir_s} already holds {}: nothing written (use --force to overwrite)",
                existing.join(", ")
            ));
        }
    }
    let host = hostname();
    let names = cert_names(host.as_deref(), &o.sans);
    let now = now_s();
    let pki = make_pki(&names, host.as_deref(), now)?;
    let (sk, pk) = auth::keygen()?;
    let claims = auth::Claims {
        v: 2,
        kid: KID.into(),
        sub: "admin".into(),
        vols: vec!["*".into()],
        mode: "rw".into(),
        iat: now,
        exp: now + ttl,
        admin: true,
    };
    let token = auth::mint(&sk, &claims)?;
    let keys = format!(
        "# public keys that verify bloom tokens (BLOOMD_TOKEN_PUBKEYS_FILE): kid base64(Ed25519 public key); the private key of k1 is signing.pk8\n{}\n",
        auth::pub_line(KID, &pk)
    );
    let toml = config_text(&o.listen, o.dsn.as_deref());
    // the file must load as is (and the token verify with the keys): checked before anything is written
    crate::config::settings(&toml, &dir)
        .map_err(|e| format!("internal error: the generated bloom.toml does not load: {e}"))?;
    auth::verify(&token, &auth::KeySet::parse(&keys)?, now)
        .map_err(|e| format!("internal error: the admin token does not verify: {}", e.why()))?;

    let w = |name: &str, data: &[u8], mode: u32| write_file(&dir.join(name), data, mode, o.force);
    w("ca.pem", pki.ca_pem.as_bytes(), 0o644)?;
    w("ca.key", pki.ca_key.as_bytes(), 0o600)?;
    w("tls.crt", pki.cert_pem.as_bytes(), 0o644)?;
    w("tls.key", pki.cert_key.as_bytes(), 0o600)?;
    w("signing.pk8", &sk, 0o600)?;
    w("keys", keys.as_bytes(), 0o644)?;
    w("admin.token", format!("{token}\n").as_bytes(), 0o600)?;
    w("bloom.toml", toml.as_bytes(), 0o600)?;
    let objects = dir.join("objects");
    if !objects.exists() {
        std::fs::create_dir(&objects).map_err(|e| format!("cannot create {}: {e}", objects.display()))?;
    }

    let exe = std::env::current_exe().ok();
    let server_bin = exe
        .as_ref()
        .and_then(|p| p.to_str())
        .unwrap_or("bloom-server")
        .to_string();
    let mint_bin = exe
        .as_ref()
        .map(|p| p.with_file_name("bloom-mint"))
        .filter(|p| p.exists())
        .and_then(|p| p.to_str().map(str::to_string))
        .unwrap_or_else(|| "bloom-mint".into());
    let url = format!(
        "https://{}:{}",
        url_host(&listen, &o.sans, host.as_deref()),
        listen.port()
    );
    let dsn_note = if o.dsn.is_some() {
        String::new()
    } else {
        format!("\n 0. Point [database] dsn in {dir_s}/bloom.toml at your PostgreSQL (now: {DEFAULT_DSN}).\n")
    };
    Ok(format!(
        r#"bloom-server init: wrote {dir_s}
  ca.pem, ca.key (key 0600)   certificate authority, valid until {ca_until} (clients need ca.pem; keep ca.key private, it can sign more certificates)
  tls.crt, tls.key (key 0600) server certificate, valid until {cert_until}, for: {names}
  signing.pk8 (0600), keys    token signing key (Ed25519, kid {KID}) and its public key line
  admin.token (0600)          operator token: sub admin, every volume, rw, admin; expires {exp} ({ttl_text})
  bloom.toml (0600)           server configuration (TLS, signed tokens, PostgreSQL, local object store in objects/)
  0600 = readable by the owner only; ca.pem, tls.crt and keys are 0644

Next steps:
{dsn_note}
 1. Start the server:
      {server_bin} --config {dir_s}/bloom.toml

 2. Use it from a client (copy ca.pem and the token to the client machine; the URL host must reach this machine):
      export BLOOM_URL={url} BLOOM_CA={dir_s}/ca.pem BLOOM_TOKEN_FILE={dir_s}/admin.token
      bloom volumes

 3. Mint a token per user or machine (rw, 24h by default; --ttl 30d, --mode ro, --volume a,b, --admin):
      {mint_bin} mint --key {dir_s}/signing.pk8 --kid {KID} --sub NAME --volume VOL > NAME.token
"#,
        ca_until = pki.ca_until,
        cert_until = pki.cert_until,
        names = names.join(", "),
        exp = ymd(civil(now + ttl)),
        ttl_text = o.ttl
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn options() {
        let o = parse(&args("")).unwrap().unwrap();
        assert_eq!(
            (o.dir, o.listen.as_str(), o.ttl.as_str(), o.force, o.dsn),
            (PathBuf::from("bloom-server"), "0.0.0.0:8443", "30d", false, None)
        );
        let o = parse(&args(
            "/srv/b --san a.example --san=10.0.0.5 --dsn host=db --listen 127.0.0.1:9443 --ttl 7d --force",
        ))
        .unwrap()
        .unwrap();
        assert_eq!(
            o,
            Opts {
                dir: "/srv/b".into(),
                sans: vec!["a.example".into(), "10.0.0.5".into()],
                dsn: Some("host=db".into()),
                listen: "127.0.0.1:9443".into(),
                ttl: "7d".into(),
                force: true
            }
        );
        assert!(parse(&args("--help")).unwrap().is_none());
        assert!(parse(&args("--bogus")).unwrap_err().contains("--bogus"));
        assert!(parse(&args("a b")).unwrap_err().contains("unexpected argument b"));
        assert!(parse(&args("--san")).unwrap_err().contains("--san needs a value"));
        assert_eq!(
            (ttl_s("30d"), ttl_s("12h"), ttl_s("90m"), ttl_s("45s")),
            (Ok(2_592_000), Ok(43_200), Ok(5_400), Ok(45))
        );
        for bad in ["", "30", "d", "0d", "-1d", "1w", "日", "99999999999999999d"] {
            assert!(ttl_s(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn civil_dates() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(1_369_353_600), (2013, 5, 24));
        assert_eq!(civil(951_782_400), (2000, 2, 29));
    }

    #[test]
    fn names_and_url_host() {
        let n = cert_names(
            Some("node1"),
            &[
                "Bloom-Server".into(),
                "10.1.2.3".into(),
                "node1".into(),
                "files.example.com".into(),
            ],
        );
        assert_eq!(
            n,
            [
                "bloom-server",
                "localhost",
                "127.0.0.1",
                "node1",
                "10.1.2.3",
                "files.example.com"
            ]
        );
        assert_eq!(cert_names(None, &[]), ["bloom-server", "localhost", "127.0.0.1"]);
        let any: std::net::SocketAddr = "0.0.0.0:8443".parse().unwrap();
        assert_eq!(
            url_host(&any, &["files.example.com".into()], Some("node1")),
            "files.example.com"
        );
        assert_eq!(url_host(&any, &[], Some("node1")), "node1");
        assert_eq!(url_host(&any, &[], None), "127.0.0.1");
        assert_eq!(
            url_host(&"127.0.0.1:1".parse().unwrap(), &["x".into()], Some("node1")),
            "127.0.0.1"
        );
        assert_eq!(url_host(&"[::1]:1".parse().unwrap(), &[], None), "[::1]");
    }

    #[test]
    fn the_written_config_loads_as_is() {
        let base = Path::new("/srv/bloom-server");
        let v = crate::config::settings(&config_text("0.0.0.0:8443", None), base).unwrap();
        let get = |var: &str| v.iter().find(|s| s.var == var).map(|s| s.value.as_str());
        assert_eq!(get("LISTEN"), Some("0.0.0.0:8443"));
        assert_eq!(get("METRICS_LISTEN"), Some("127.0.0.1:9090"));
        assert_eq!(get("BLOOMD_PG_DSN"), Some(DEFAULT_DSN));
        assert_eq!(get("TLS_CERT"), Some("/srv/bloom-server/tls.crt"));
        assert_eq!(get("TLS_KEY"), Some("/srv/bloom-server/tls.key"));
        assert_eq!(get("BLOOMD_STATIC_TOKEN"), Some("off"));
        assert_eq!(get("BLOOMD_TOKEN_PUBKEYS_FILE"), Some("/srv/bloom-server/keys"));
        assert_eq!(get("BLOOMD_CHUNK_STORE"), Some("dir"));
        assert_eq!(get("BLOOMD_CHUNK_DIR"), Some("/srv/bloom-server/objects"));
        assert_eq!(get("BLOOMD_CHUNK_STANDIN_LISTEN"), Some("127.0.0.1:9099"));
        assert_eq!(get("BLOOMD_CHUNK_PUBLIC_URL"), Some("http://127.0.0.1:9099"));
        assert_eq!(get("BLOOMD_BLOCK_VOLUMES"), Some("*"));
        assert_eq!(
            (get("BLOOMD_TAGS"), get("BLOOMD_BRANCH_GC"), get("BLOOMD_XATTR")),
            (Some("1"), Some("1"), Some("1"))
        );
        assert_eq!(get("BLOOMD_PLAINTEXT"), None);
        // a --dsn with quotes and backslashes survives the TOML round trip
        let dsn = r#"host=db password='p"w\x' dbname=t"#;
        let v = crate::config::settings(&config_text("[::]:8443", Some(dsn)), base).unwrap();
        assert_eq!(
            v.iter().find(|s| s.var == "BLOOMD_PG_DSN").map(|s| s.value.as_str()),
            Some(dsn)
        );
    }

    /// init end to end in a temp dir: the files, their modes, the certificate chain (rustls/webpki, name bloom-server), the token, no overwrite without --force.
    #[test]
    fn init_writes_a_working_setup() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = std::env::temp_dir().join(format!("bloom-init-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let o = Opts {
            dir: dir.join("setup"),
            sans: vec!["files.example.com".into()],
            dsn: None,
            listen: "0.0.0.0:8443".into(),
            ttl: "2d".into(),
            force: false,
        };
        let out = run(&o).unwrap();
        let d = std::fs::canonicalize(dir.join("setup")).unwrap();
        assert!(out.contains(&format!("--config {}/bloom.toml", d.display())), "{out}");
        assert!(out.contains("export BLOOM_URL=https://files.example.com:8443"), "{out}");
        assert!(
            out.contains(&format!(
                "--key {}/signing.pk8 --kid k1 --sub NAME --volume VOL",
                d.display()
            )),
            "{out}"
        );
        for (f, mode) in [
            ("ca.pem", 0o644),
            ("ca.key", 0o600),
            ("tls.crt", 0o644),
            ("tls.key", 0o600),
            ("signing.pk8", 0o600),
            ("keys", 0o644),
            ("admin.token", 0o600),
            ("bloom.toml", 0o600),
        ] {
            assert_eq!(
                std::fs::metadata(d.join(f)).unwrap().permissions().mode() & 0o777,
                mode,
                "{f}"
            );
        }
        // the token verifies with the written keys and carries the operator claims
        let keys = auth::KeySet::parse(&std::fs::read_to_string(d.join("keys")).unwrap()).unwrap();
        let c = auth::verify(
            std::fs::read_to_string(d.join("admin.token")).unwrap().trim(),
            &keys,
            now_s(),
        )
        .unwrap();
        assert_eq!(
            (
                c.sub.as_str(),
                c.vols.clone(),
                c.mode.as_str(),
                c.admin,
                c.kid.as_str(),
                c.exp - c.iat
            ),
            ("admin", vec!["*".to_string()], "rw", true, "k1", 2 * 86_400)
        );
        // the signing key mints tokens the keys accept (what bloom-mint does with it)
        let sk = std::fs::read(d.join("signing.pk8")).unwrap();
        assert!(
            auth::verify(
                &auth::mint(
                    &sk,
                    &auth::Claims {
                        sub: "alice".into(),
                        vols: vec!["v1".into()],
                        admin: false,
                        ..c.clone()
                    }
                )
                .unwrap(),
                &keys,
                now_s()
            )
            .is_ok()
        );
        // the server certificate chains to ca.pem for the names the clients use, and the key pair loads into rustls
        let pem = |f: &str| std::fs::read(d.join(f)).unwrap();
        let ca = rustls::pki_types::CertificateDer::from(pem_der(&pem("ca.pem")));
        let leaf = rustls::pki_types::CertificateDer::from(pem_der(&pem("tls.crt")));
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca).unwrap();
        // rustls 0.23.48 deprecates its ring provider (no post-quantum key exchange); moving to aws-lc-rs is a separate decision
        #[allow(deprecated)]
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let verifier =
            rustls::client::WebPkiServerVerifier::builder_with_provider(std::sync::Arc::new(roots), provider.clone())
                .build()
                .unwrap();
        let host = hostname();
        for name in ["bloom-server", "localhost", "127.0.0.1", "files.example.com"]
            .into_iter()
            .chain(host.as_deref())
        {
            let sn = rustls::pki_types::ServerName::try_from(name.to_string()).unwrap();
            rustls::client::danger::ServerCertVerifier::verify_server_cert(
                &*verifier,
                &leaf,
                &[],
                &sn,
                &[],
                rustls::pki_types::UnixTime::now(),
            )
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        }
        let other = rustls::pki_types::ServerName::try_from("not-bloom".to_string()).unwrap();
        assert!(
            rustls::client::danger::ServerCertVerifier::verify_server_cert(
                &*verifier,
                &leaf,
                &[],
                &other,
                &[],
                rustls::pki_types::UnixTime::now()
            )
            .is_err()
        );
        // rustls 0.23.48 deprecates its ring provider (no post-quantum key exchange); moving to aws-lc-rs is a separate decision
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let tls = tonic::transport::ServerTlsConfig::new()
            .identity(tonic::transport::Identity::from_pem(pem("tls.crt"), pem("tls.key")));
        assert!(
            tonic::transport::Server::builder().tls_config(tls).is_ok(),
            "the server loads tls.crt + tls.key"
        );
        // a second run refuses to overwrite and writes nothing; --force replaces everything (a new CA)
        let before = pem("ca.pem");
        let e = run(&o).unwrap_err();
        assert!(e.contains("already holds") && e.contains("--force"), "{e}");
        assert_eq!(pem("ca.pem"), before);
        run(&Opts { force: true, ..o }).unwrap();
        assert_ne!(pem("ca.pem"), before);
        assert_eq!(
            std::fs::metadata(d.join("ca.key")).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The DER of the first PEM block.
    fn pem_der(pem: &[u8]) -> Vec<u8> {
        use base64::Engine as _;
        let t = std::str::from_utf8(pem).unwrap();
        let body: String = t
            .lines()
            .skip_while(|l| !l.starts_with("-----BEGIN"))
            .skip(1)
            .take_while(|l| !l.starts_with("-----END"))
            .collect();
        base64::engine::general_purpose::STANDARD.decode(body).unwrap()
    }
}
