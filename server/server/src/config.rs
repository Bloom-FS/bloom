//! `bloom-server --config FILE` (or `BLOOM_SERVER_CONFIG=FILE`): a TOML file that fills in environment variables.
//!
//! Every setting of the server is an environment variable (docs/OPERATIONS.md), read all over the code. The file does not
//! replace that: each setting it holds is turned into its variable, which is set ONLY when the environment does not already
//! have it (the environment wins), before anything reads the environment and before any thread exists.
//! Relative paths are resolved against the directory of the file. An unknown section or key is an error that names it.
//!
//! ```toml
//! [server]        listen, metrics_listen, default_volume
//! [database]      dsn
//! [tls]           cert, key (paths), plaintext (true = loopback only, "any" = any address, false)
//! [auth]          static_token (bool), token_file, public_keys (paths)
//! [object_store]  kind, dir (path), public_url, listen, endpoint, public_endpoint, bucket, region, prefix,
//!                 access_key_id, secret_access_key, path_style (bool), signature_version (2|4)
//! [volumes]       block_prefixes (array of strings), default_quota_bytes (int)
//! [features]      tags, branch_gc, xattr (bools)
//! [env]           ANY_VARIABLE = "string" | int | bool (true = "1", false = "0"): the other BLOOMD_* knobs
//! ```
use std::path::{Path, PathBuf};

/// How a value of the file becomes the value of its environment variable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// a string, as is
    Str,
    /// a string path, resolved against the directory of the file
    Path,
    /// a bool: true = "1", false = the variable is not set (the feature switches, BLOOMD_PLAINTEXT)
    Flag,
    /// a bool: "on" | "off"
    OnOff,
    /// a bool: "1" | "0"
    OneZero,
    /// an integer, 2 or 4
    SigV,
    /// plaintext gRPC: true = "1" (loopback addresses only), "any" = "any" (any address: a container whose port is published on loopback,
    /// or a TLS-terminating proxy in front), false = not set
    Plain,
    /// an integer >= 0
    Uint,
    /// an array of volume id prefixes, comma-joined; `*` = every volume
    Prefixes,
}

/// (section, key, variable, kind)
const SCHEMA: &[(&str, &str, &str, Kind)] = &[
    ("server", "listen", "LISTEN", Kind::Str),
    ("server", "metrics_listen", "METRICS_LISTEN", Kind::Str),
    ("server", "default_volume", "BLOOM_FS_VOLUME", Kind::Str),
    ("database", "dsn", "BLOOMD_PG_DSN", Kind::Str),
    ("tls", "cert", "TLS_CERT", Kind::Path),
    ("tls", "key", "TLS_KEY", Kind::Path),
    ("tls", "plaintext", "BLOOMD_PLAINTEXT", Kind::Plain),
    ("auth", "static_token", "BLOOMD_STATIC_TOKEN", Kind::OnOff),
    ("auth", "token_file", "TOKEN_FILE", Kind::Path),
    ("auth", "public_keys", "BLOOMD_TOKEN_PUBKEYS_FILE", Kind::Path),
    ("object_store", "kind", "BLOOMD_CHUNK_STORE", Kind::Str),
    ("object_store", "dir", "BLOOMD_CHUNK_DIR", Kind::Path),
    ("object_store", "public_url", "BLOOMD_CHUNK_PUBLIC_URL", Kind::Str),
    ("object_store", "listen", "BLOOMD_CHUNK_STANDIN_LISTEN", Kind::Str),
    ("object_store", "endpoint", "BLOOMD_CHUNK_ENDPOINT", Kind::Str),
    (
        "object_store",
        "public_endpoint",
        "BLOOMD_CHUNK_PUBLIC_ENDPOINT",
        Kind::Str,
    ),
    ("object_store", "bucket", "BLOOMD_CHUNK_BUCKET", Kind::Str),
    ("object_store", "region", "BLOOMD_CHUNK_REGION", Kind::Str),
    ("object_store", "prefix", "BLOOMD_CHUNK_PREFIX", Kind::Str),
    ("object_store", "access_key_id", "BLOOMD_CHUNK_ACCESS_KEY_ID", Kind::Str),
    (
        "object_store",
        "secret_access_key",
        "BLOOMD_CHUNK_SECRET_ACCESS_KEY",
        Kind::Str,
    ),
    ("object_store", "path_style", "BLOOMD_CHUNK_PATH_STYLE", Kind::OneZero),
    ("object_store", "signature_version", "BLOOMD_CHUNK_SIGV", Kind::SigV),
    ("volumes", "block_prefixes", "BLOOMD_BLOCK_VOLUMES", Kind::Prefixes),
    (
        "volumes",
        "default_quota_bytes",
        "BLOOMD_VOLUME_QUOTA_BYTES",
        Kind::Uint,
    ),
    ("features", "tags", "BLOOMD_TAGS", Kind::Flag),
    ("features", "branch_gc", "BLOOMD_BRANCH_GC", Kind::Flag),
    ("features", "xattr", "BLOOMD_XATTR", Kind::Flag),
];
const SECTIONS: &[&str] = &[
    "server",
    "database",
    "tls",
    "auth",
    "object_store",
    "volumes",
    "features",
    "env",
];

/// One variable the file sets: `key` is where it comes from (`tls.cert`, `env.BLOOMD_GC_APPLY`), for messages. Never log `value`: it may be a secret.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub var: String,
    pub value: String,
    pub key: String,
}

fn type_name(v: &toml::Value) -> &'static str {
    match v {
        toml::Value::String(_) => "a string",
        toml::Value::Integer(_) => "an integer",
        toml::Value::Float(_) => "a float",
        toml::Value::Boolean(_) => "a boolean",
        toml::Value::Datetime(_) => "a date",
        toml::Value::Array(_) => "an array",
        toml::Value::Table(_) => "a table",
    }
}

/// The value of `key` for its variable, `None` = the variable is not set (a false feature flag).
fn convert(key: &str, kind: Kind, v: &toml::Value, base: &Path) -> Result<Option<String>, String> {
    let want = |what: &str| format!("`{key}`: expected {what}, got {}", type_name(v));
    Ok(match kind {
        Kind::Str => Some(v.as_str().ok_or_else(|| want("a string"))?.to_string()),
        Kind::Path => {
            let p = v.as_str().ok_or_else(|| want("a string (a path)"))?;
            if p.is_empty() {
                return Err(format!("`{key}`: empty path"));
            }
            let p = Path::new(p);
            Some(
                if p.is_absolute() { p.to_path_buf() } else { base.join(p) }
                    .to_str()
                    .ok_or_else(|| format!("`{key}`: the resolved path is not UTF-8"))?
                    .to_string(),
            )
        }
        Kind::Flag => v
            .as_bool()
            .ok_or_else(|| want("true or false"))?
            .then(|| "1".to_string()),
        Kind::OnOff => Some(
            if v.as_bool().ok_or_else(|| want("true or false"))? {
                "on"
            } else {
                "off"
            }
            .to_string(),
        ),
        Kind::OneZero => Some(
            if v.as_bool().ok_or_else(|| want("true or false"))? {
                "1"
            } else {
                "0"
            }
            .to_string(),
        ),
        Kind::Plain => match (v.as_bool(), v.as_str()) {
            (Some(b), _) => b.then(|| "1".to_string()),
            (_, Some("any")) => Some("any".to_string()),
            _ => return Err(want("true, false or \"any\"")),
        },
        Kind::SigV => match v.as_integer().ok_or_else(|| want("2 or 4"))? {
            n @ (2 | 4) => Some(n.to_string()),
            n => return Err(format!("`{key}`: expected 2 or 4, got {n}")),
        },
        Kind::Uint => match v.as_integer().ok_or_else(|| want("an integer"))? {
            n if n >= 0 => Some(n.to_string()),
            n => return Err(format!("`{key}`: expected an integer >= 0, got {n}")),
        },
        Kind::Prefixes => {
            let items = v.as_array().ok_or_else(|| want("an array of strings"))?;
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                let p = it
                    .as_str()
                    .ok_or_else(|| format!("`{key}`: expected an array of strings, got {} in it", type_name(it)))?
                    .trim();
                if p.is_empty() {
                    return Err(format!(
                        "`{key}`: an empty prefix is ignored by the server; write \"*\" to make every volume a block volume"
                    ));
                }
                if p.contains(',') {
                    return Err(format!("`{key}`: a prefix cannot contain a comma: {p:?}"));
                }
                out.push(p.to_string());
            }
            Some(out.join(","))
        }
    })
}

/// A plausible environment variable name: `[A-Za-z_][A-Za-z0-9_]*`.
fn is_var_name(k: &str) -> bool {
    k.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Every variable `text` (the content of a config file whose directory is `base`) sets, in the order of [`SCHEMA`], then `[env]`.
pub fn settings(text: &str, base: &Path) -> Result<Vec<Setting>, String> {
    let doc: toml::Table = text
        .parse()
        .map_err(|e: toml::de::Error| e.to_string().trim_end().to_string())?;
    // unknown sections and keys first: a typo must never be silent
    for (sec, val) in &doc {
        if !SECTIONS.contains(&sec.as_str()) {
            return Err(if val.is_table() {
                format!("unknown section [{sec}] (known sections: {})", SECTIONS.join(", "))
            } else {
                format!(
                    "unknown key `{sec}`: every setting belongs in a section ({})",
                    SECTIONS.join(", ")
                )
            });
        }
        let tab = val
            .as_table()
            .ok_or_else(|| format!("`{sec}` must be a section ([{sec}]), got {}", type_name(val)))?;
        if sec == "env" {
            continue;
        }
        for key in tab.keys() {
            if !SCHEMA.iter().any(|(s, k, _, _)| s == sec && k == key) {
                let known: Vec<&str> = SCHEMA.iter().filter(|(s, ..)| s == sec).map(|(_, k, ..)| *k).collect();
                return Err(format!(
                    "unknown key `{sec}.{key}` (known keys of [{sec}]: {})",
                    known.join(", ")
                ));
            }
        }
    }
    let mut out = Vec::new();
    for (sec, key, var, kind) in SCHEMA {
        let Some(v) = doc.get(*sec).and_then(|t| t.get(*key)) else {
            continue;
        };
        let name = format!("{sec}.{key}");
        if let Some(value) = convert(&name, *kind, v, base)? {
            out.push(Setting {
                var: (*var).to_string(),
                value,
                key: name,
            });
        }
    }
    if let Some(env) = doc.get("env").and_then(toml::Value::as_table) {
        for (var, v) in env {
            let name = format!("env.{var}");
            if !is_var_name(var) {
                return Err(format!(
                    "`{name}`: not an environment variable name (letters, digits and _)"
                ));
            }
            if let Some(other) = out.iter().find(|s| s.var == *var) {
                return Err(format!(
                    "{var} is set twice: by `{}` and by `{name}`; keep one",
                    other.key
                ));
            }
            let value = match v {
                toml::Value::String(s) => s.clone(),
                toml::Value::Integer(n) => n.to_string(),
                toml::Value::Boolean(b) => if *b { "1" } else { "0" }.to_string(),
                other => {
                    return Err(format!(
                        "`{name}`: expected a string, an integer or a boolean, got {}",
                        type_name(other)
                    ));
                }
            };
            out.push(Setting {
                var: var.clone(),
                value,
                key: name,
            });
        }
    }
    if let Some(s) = out.iter().find(|s| s.value.contains('\0')) {
        return Err(format!("`{}`: a value cannot contain a NUL character", s.key));
    }
    Ok(out)
}

/// Splits `settings` into (to set, kept from the environment): a variable `is_set` in the environment keeps its value.
pub fn plan(settings: Vec<Setting>, is_set: impl Fn(&str) -> bool) -> (Vec<Setting>, Vec<Setting>) {
    settings.into_iter().partition(|s| !is_set(&s.var))
}

/// What a config file did, for the startup log (variable names and keys only, never values).
#[derive(Debug)]
pub struct Loaded {
    pub file: PathBuf,
    pub set: Vec<Setting>,
    pub kept: Vec<Setting>,
}
impl Loaded {
    pub fn log(&self) {
        let names = |v: &[Setting]| v.iter().map(|s| s.var.as_str()).collect::<Vec<_>>().join(",");
        tracing::info!(file = %self.file.display(), set = %names(&self.set), kept_from_environment = %names(&self.kept), "config file loaded");
    }
}

/// Reads the config file `path`: (its absolute path, every variable it sets).
pub fn load(path: &Path) -> Result<(PathBuf, Vec<Setting>), String> {
    let file = std::path::absolute(path).map_err(|e| format!("config file {}: {e}", path.display()))?;
    let text =
        std::fs::read_to_string(&file).map_err(|e| format!("cannot read config file {}: {e}", file.display()))?;
    let base = file.parent().unwrap_or(Path::new("/")).to_path_buf();
    let all = settings(&text, &base).map_err(|e| format!("config file {}: {e}", file.display()))?;
    Ok((file, all))
}

/// Reads `path` and sets every variable it holds that the environment does not already have.
///
/// # Safety
/// Calls `std::env::set_var`: no other thread may exist (call it first thing in `main`, before the tokio runtime is built).
pub unsafe fn apply(path: &Path) -> Result<Loaded, String> {
    let (file, all) = load(path)?;
    let (set, kept) = plan(all, |k| std::env::var_os(k).is_some());
    // SAFETY: the caller guarantees that this process has no other thread yet.
    for s in &set {
        unsafe { std::env::set_var(&s.var, &s.value) }
    }
    Ok(Loaded { file, set, kept })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn get(v: &[Setting], var: &str) -> Option<String> {
        v.iter().find(|s| s.var == var).map(|s| s.value.clone())
    }
    fn ok(text: &str) -> Vec<Setting> {
        settings(text, Path::new("/etc/bloom")).unwrap()
    }
    fn err(text: &str) -> String {
        settings(text, Path::new("/etc/bloom")).unwrap_err()
    }

    #[test]
    fn every_key_maps_to_its_variable() {
        let v = ok(r#"
            [server]
            listen = "0.0.0.0:8443"
            metrics_listen = "127.0.0.1:9090"
            default_volume = "vol-7"
            [database]
            dsn = "host=db user=bloom password=secret dbname=t1"
            [tls]
            cert = "tls.crt"
            key = "/abs/tls.key"
            plaintext = true
            [auth]
            static_token = false
            token_file = "sub/token"
            public_keys = "keys"
            [object_store]
            kind = "s3"
            dir = "objects"
            public_url = "http://127.0.0.1:9099"
            listen = "127.0.0.1:9099"
            endpoint = "http://minio:9000"
            public_endpoint = "http://127.0.0.1:9000"
            bucket = "b"
            region = "eu-west-1"
            prefix = "chunks/"
            access_key_id = "AK"
            secret_access_key = "SK"
            path_style = false
            signature_version = 4
            [volumes]
            block_prefixes = ["blk-", "tmp-"]
            default_quota_bytes = 10737418240
            [features]
            tags = true
            branch_gc = true
            xattr = true
        "#);
        let want = [
            ("LISTEN", "0.0.0.0:8443"),
            ("METRICS_LISTEN", "127.0.0.1:9090"),
            ("BLOOM_FS_VOLUME", "vol-7"),
            ("BLOOMD_PG_DSN", "host=db user=bloom password=secret dbname=t1"),
            ("TLS_CERT", "/etc/bloom/tls.crt"),
            ("TLS_KEY", "/abs/tls.key"),
            ("BLOOMD_PLAINTEXT", "1"),
            ("BLOOMD_STATIC_TOKEN", "off"),
            ("TOKEN_FILE", "/etc/bloom/sub/token"),
            ("BLOOMD_TOKEN_PUBKEYS_FILE", "/etc/bloom/keys"),
            ("BLOOMD_CHUNK_STORE", "s3"),
            ("BLOOMD_CHUNK_DIR", "/etc/bloom/objects"),
            ("BLOOMD_CHUNK_PUBLIC_URL", "http://127.0.0.1:9099"),
            ("BLOOMD_CHUNK_STANDIN_LISTEN", "127.0.0.1:9099"),
            ("BLOOMD_CHUNK_ENDPOINT", "http://minio:9000"),
            ("BLOOMD_CHUNK_PUBLIC_ENDPOINT", "http://127.0.0.1:9000"),
            ("BLOOMD_CHUNK_BUCKET", "b"),
            ("BLOOMD_CHUNK_REGION", "eu-west-1"),
            ("BLOOMD_CHUNK_PREFIX", "chunks/"),
            ("BLOOMD_CHUNK_ACCESS_KEY_ID", "AK"),
            ("BLOOMD_CHUNK_SECRET_ACCESS_KEY", "SK"),
            ("BLOOMD_CHUNK_PATH_STYLE", "0"),
            ("BLOOMD_CHUNK_SIGV", "4"),
            ("BLOOMD_BLOCK_VOLUMES", "blk-,tmp-"),
            ("BLOOMD_VOLUME_QUOTA_BYTES", "10737418240"),
            ("BLOOMD_TAGS", "1"),
            ("BLOOMD_BRANCH_GC", "1"),
            ("BLOOMD_XATTR", "1"),
        ];
        assert_eq!(v.len(), want.len(), "{v:?}");
        assert_eq!(v.len(), SCHEMA.len(), "every schema key is covered by this test");
        for (var, val) in want {
            assert_eq!(get(&v, var).as_deref(), Some(val), "{var}");
        }
        assert_eq!(v.iter().find(|s| s.var == "TLS_CERT").unwrap().key, "tls.cert");
    }

    #[test]
    fn bools_flags_and_arrays() {
        // a false feature flag (and plaintext = false) sets nothing; on/off and 1/0 bools always set their variable
        let v = ok(
            "[features]\ntags = false\nbranch_gc = true\nxattr = false\n[tls]\nplaintext = false\n[auth]\nstatic_token = true\n[object_store]\npath_style = true\n",
        );
        assert_eq!(get(&v, "BLOOMD_TAGS"), None);
        assert_eq!(get(&v, "BLOOMD_XATTR"), None);
        assert_eq!(get(&v, "BLOOMD_PLAINTEXT"), None);
        assert_eq!(
            get(&ok("[tls]\nplaintext = true\n"), "BLOOMD_PLAINTEXT").as_deref(),
            Some("1")
        );
        assert_eq!(
            get(&ok("[tls]\nplaintext = \"any\"\n"), "BLOOMD_PLAINTEXT").as_deref(),
            Some("any")
        );
        assert_eq!(get(&v, "BLOOMD_BRANCH_GC").as_deref(), Some("1"));
        assert_eq!(get(&v, "BLOOMD_STATIC_TOKEN").as_deref(), Some("on"));
        assert_eq!(get(&v, "BLOOMD_CHUNK_PATH_STYLE").as_deref(), Some("1"));
        assert_eq!(
            get(&ok("[volumes]\nblock_prefixes = [\"*\"]"), "BLOOMD_BLOCK_VOLUMES").as_deref(),
            Some("*")
        );
        assert_eq!(
            get(
                &ok("[volumes]\nblock_prefixes = [\" blk- \", \"*\"]"),
                "BLOOMD_BLOCK_VOLUMES"
            )
            .as_deref(),
            Some("blk-,*")
        );
        assert_eq!(
            get(&ok("[volumes]\nblock_prefixes = []"), "BLOOMD_BLOCK_VOLUMES").as_deref(),
            Some("")
        );
        assert!(
            err("[volumes]\nblock_prefixes = [\"\"]").contains("\"*\""),
            "an empty prefix is refused and the message points at *"
        );
        assert!(err("[volumes]\nblock_prefixes = [\"a,b\"]").contains("comma"));
        assert!(
            err("[volumes]\nblock_prefixes = \"blk-\"")
                .contains("`volumes.block_prefixes`: expected an array of strings, got a string")
        );
        assert!(err("[volumes]\nblock_prefixes = [1]").contains("got an integer in it"));
        // type errors name the key
        assert!(err("[features]\ntags = \"yes\"").contains("`features.tags`: expected true or false, got a string"));
        assert!(err("[tls]\nplaintext = 1").contains("`tls.plaintext`"));
        assert!(err("[tls]\nplaintext = \"yes\"").contains("`tls.plaintext`"));
        assert!(err("[server]\nlisten = 8443").contains("`server.listen`: expected a string, got an integer"));
        assert!(err("[object_store]\nsignature_version = 3").contains("expected 2 or 4, got 3"));
        assert!(err("[object_store]\nsignature_version = \"4\"").contains("`object_store.signature_version`"));
        assert!(err("[volumes]\ndefault_quota_bytes = -1").contains(">= 0"));
        assert!(err("[tls]\ncert = \"\"").contains("empty path"));
    }

    #[test]
    fn relative_paths_follow_the_file_and_absolute_ones_stay() {
        let v = settings("[tls]\ncert = \"tls.crt\"\nkey = \"../shared/tls.key\"\n[auth]\npublic_keys = \"/etc/keys\"\n[object_store]\ndir = \"./objects\"\n", Path::new("/srv/bloom")).unwrap();
        assert_eq!(get(&v, "TLS_CERT").as_deref(), Some("/srv/bloom/tls.crt"));
        assert_eq!(get(&v, "TLS_KEY").as_deref(), Some("/srv/bloom/../shared/tls.key"));
        assert_eq!(get(&v, "BLOOMD_TOKEN_PUBKEYS_FILE").as_deref(), Some("/etc/keys"));
        assert_eq!(get(&v, "BLOOMD_CHUNK_DIR").as_deref(), Some("/srv/bloom/./objects"));
        // strings that are not paths are never touched
        assert_eq!(
            get(
                &settings("[server]\nlisten = \"x\"", Path::new("/srv")).unwrap(),
                "LISTEN"
            )
            .as_deref(),
            Some("x")
        );
    }

    #[test]
    fn unknown_sections_and_keys_are_rejected_by_name() {
        let e = err("[server]\nlisen = \"0.0.0.0:8443\"\n");
        assert!(e.contains("unknown key `server.lisen`") && e.contains("listen"), "{e}");
        let e = err("[sever]\nlisten = \"0.0.0.0:8443\"\n");
        assert!(e.contains("unknown section [sever]"), "{e}");
        let e = err("listen = \"0.0.0.0:8443\"\n");
        assert!(e.contains("unknown key `listen`"), "{e}");
        let e = err("[object_store]\nsecret_key = \"x\"\n");
        assert!(
            e.contains("unknown key `object_store.secret_key`") && !e.contains("\"x\""),
            "the message names the key, never the value: {e}"
        );
        assert!(err("server = 1").contains("`server` must be a section ([server]), got an integer"));
        assert!(!err("[server\n").is_empty(), "a TOML syntax error is reported");
    }

    #[test]
    fn env_section_sets_variables_verbatim() {
        let v = ok(
            "[env]\nBLOOMD_GC_SCHEDULER = true\nBLOOMD_GC_APPLY = false\nBLOOMD_GC_INTERVAL_S = 600\nRUST_LOG = \"info,bloom=debug\"\n",
        );
        assert_eq!(get(&v, "BLOOMD_GC_SCHEDULER").as_deref(), Some("1"));
        assert_eq!(get(&v, "BLOOMD_GC_APPLY").as_deref(), Some("0"));
        assert_eq!(get(&v, "BLOOMD_GC_INTERVAL_S").as_deref(), Some("600"));
        assert_eq!(get(&v, "RUST_LOG").as_deref(), Some("info,bloom=debug"));
        assert_eq!(v.iter().find(|s| s.var == "RUST_LOG").unwrap().key, "env.RUST_LOG");
        assert!(
            err("[env]\nBLOOMD_X = 1.5")
                .contains("`env.BLOOMD_X`: expected a string, an integer or a boolean, got a float")
        );
        assert!(err("[env]\nBLOOMD_X = [\"a\"]").contains("got an array"));
        assert!(err("[env]\n\"BAD-NAME\" = \"1\"").contains("`env.BAD-NAME`"));
        assert!(err("[env]\n\"A=B\" = \"1\"").contains("not an environment variable name"));
        assert!(err("[env]\nX = \"a\\u0000b\"").contains("NUL"));
        let e = err("[server]\nlisten = \"a\"\n[env]\nLISTEN = \"b\"\n");
        assert!(
            e.contains("LISTEN is set twice") && e.contains("server.listen") && e.contains("env.LISTEN"),
            "{e}"
        );
    }

    #[test]
    fn the_environment_wins_over_the_file() {
        let all = ok(
            "[server]\nlisten = \"0.0.0.0:1\"\nmetrics_listen = \"127.0.0.1:2\"\n[database]\ndsn = \"host=file\"\n[env]\nBLOOMD_X = \"file\"\n",
        );
        let env = ["LISTEN", "BLOOMD_X"];
        let (set, kept) = plan(all, |k| env.contains(&k));
        let names = |v: &[Setting]| v.iter().map(|s| s.var.clone()).collect::<Vec<_>>();
        assert_eq!(names(&set), ["METRICS_LISTEN", "BLOOMD_PG_DSN"]);
        assert_eq!(names(&kept), ["LISTEN", "BLOOMD_X"]);
    }

    #[test]
    fn an_empty_file_sets_nothing() {
        assert!(ok("").is_empty());
        assert!(ok("# only a comment\n[server]\n[env]\n").is_empty());
    }

    /// `load` on a real file: relative paths follow the file, the message of an error names the file and the key.
    #[test]
    fn load_reads_a_real_file() {
        let dir = std::env::temp_dir().join(format!("bloom-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("bloom.toml");
        std::fs::write(&f, "[tls]\ncert = \"tls.crt\"\n[env]\nBLOOMD_X = \"from-file\"\n").unwrap();
        let (file, all) = load(&f).unwrap();
        assert!(file.is_absolute());
        assert_eq!(
            get(&all, "TLS_CERT").as_deref(),
            Some(dir.join("tls.crt").to_str().unwrap())
        );
        let (set, kept) = plan(all, |k| k == "BLOOMD_X");
        assert_eq!((set.len(), kept.len()), (1, 1));
        std::fs::write(&f, "[server]\nlistne = \"x\"\n").unwrap();
        let e = load(&f).unwrap_err();
        assert!(e.contains("bloom.toml") && e.contains("`server.listne`"), "{e}");
        assert!(
            load(&dir.join("missing.toml"))
                .unwrap_err()
                .contains("cannot read config file")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
