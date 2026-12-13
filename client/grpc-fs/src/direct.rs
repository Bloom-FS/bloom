//! Direct extent transfer: PUT / GET of immutable extents (objects of the chunk store) against presigned S3 URLs that the
//! SERVER hands out. This module holds no credential and never sees one: a URL is a bearer and is never logged (see `redact`).
//!
//! A deliberately small blocking HTTP/1.1 client (plain TCP for local stand-ins, rustls for https) with a keep-alive pool, bounded retries with
//! jitter, resume of a cut download (`Range: bytes=n-`), an optional hedged GET, SHA-256 / CRC32C verification and a byte budget (`MemGate`).
//! The rest of the client is thread-based (one blocking call per worker), so this is too: no async spreads into stream.rs / prefetch.rs.
use crate::poison::Unpoison;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

// ------------------------------------------------------------------------------------------------ hashes
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let d = ring::digest::digest(&ring::digest::SHA256, data);
    let mut o = [0u8; 32];
    o.copy_from_slice(d.as_ref());
    o
}
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn crc_table() -> &'static [[u32; 256]; 8] {
    static T: OnceLock<[[u32; 256]; 8]> = OnceLock::new();
    T.get_or_init(|| {
        let mut t = [[0u32; 256]; 8];
        for i in 0..256u32 {
            let mut c = i;
            for _ in 0..8 {
                c = if c & 1 != 0 { (c >> 1) ^ 0x82F6_3B78 } else { c >> 1 };
            }
            t[0][i as usize] = c;
        }
        for i in 0..256 {
            for k in 1..8 {
                let p = t[k - 1][i];
                t[k][i] = (p >> 8) ^ t[0][(p & 0xff) as usize];
            }
        }
        t
    })
}
/// CRC-32C (Castagnoli), slicing-by-8
pub fn crc32c(data: &[u8]) -> u32 {
    let t = crc_table();
    let mut c = !0u32;
    let mut d = data;
    while d.len() >= 8 {
        let x = u32::from_le_bytes([d[0], d[1], d[2], d[3]]) ^ c;
        let y = u32::from_le_bytes([d[4], d[5], d[6], d[7]]);
        c = t[7][(x & 0xff) as usize]
            ^ t[6][((x >> 8) & 0xff) as usize]
            ^ t[5][((x >> 16) & 0xff) as usize]
            ^ t[4][(x >> 24) as usize]
            ^ t[3][(y & 0xff) as usize]
            ^ t[2][((y >> 8) & 0xff) as usize]
            ^ t[1][((y >> 16) & 0xff) as usize]
            ^ t[0][(y >> 24) as usize];
        d = &d[8..];
    }
    for b in d {
        c = (c >> 8) ^ t[0][((c ^ *b as u32) & 0xff) as usize];
    }
    !c
}

// ------------------------------------------------------------------------------------------------ errors
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// network trouble, 5xx, 429, 408: retried (already exhausted when you see it)
    Transient,
    /// 403 that says the URL expired or the clock is off: ask the server for a fresh URL
    Expired,
    /// 404: the object is not there (permanent for this URL)
    NotFound,
    /// any other 4xx, bad URL, protocol error
    Permanent,
    /// the bytes arrived but do not match the hash the server gave us: never retried silently beyond one fresh GET
    Corrupt,
}
#[derive(Debug, Clone)]
pub struct DErr {
    pub kind: Kind,
    pub msg: String,
}
impl std::fmt::Display for DErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.msg)
    }
}
impl std::error::Error for DErr {}
fn derr(kind: Kind, msg: impl Into<String>) -> DErr {
    DErr { kind, msg: msg.into() }
}

/// `https://host/prefix/…last8` : everything that could be a credential (the query string, userinfo, most of the path) is dropped
pub fn redact(url: &str) -> String {
    let u = url.split('?').next().unwrap_or("");
    let (sch, rest) = u.split_once("://").unwrap_or(("?", u));
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
    let tail: String = path
        .chars()
        .rev()
        .take(8)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{sch}://{host}/…{tail}")
}

struct Url {
    tls: bool,
    host: String,
    port: u16,
    target: String,
}
fn parse_url(u: &str) -> Result<Url, DErr> {
    let (tls, rest) = if let Some(r) = u.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = u.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(derr(Kind::Permanent, "url is neither http nor https"));
    };
    let (auth, target) = match rest.find(|c| c == '/' || c == '?') {
        Some(i) => (
            &rest[..i],
            if rest.as_bytes()[i] == b'/' {
                rest[i..].to_string()
            } else {
                format!("/{}", &rest[i..])
            },
        ),
        None => (rest, "/".to_string()),
    };
    if auth.contains(['@', ' ', '\r', '\n']) || auth.is_empty() {
        return Err(derr(Kind::Permanent, "bad url authority"));
    }
    let (host, port) = match auth.rsplit_once(':') {
        Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) && !p.is_empty() => {
            (h.to_string(), p.parse().map_err(|_| derr(Kind::Permanent, "bad port"))?)
        }
        _ => (auth.to_string(), if tls { 443 } else { 80 }),
    };
    if target.contains(['\r', '\n', ' ']) {
        return Err(derr(Kind::Permanent, "control character in url"));
    }
    Ok(Url {
        tls,
        host,
        port,
        target,
    })
}

// ------------------------------------------------------------------------------------------------ connection + pool
trait Rw: Read + Write + Send {}
impl<T: Read + Write + Send> Rw for T {}
struct Conn {
    io: Box<dyn Rw>,
    tcp: TcpStream,
}

fn tls_cfg() -> Result<Arc<rustls::ClientConfig>, rustls::Error> {
    static C: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    if let Some(c) = C.get() {
        return Ok(c.clone());
    }
    let cfg = {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        // test CA (a local https stand-in): BLOOM_S3_CA=/path/ca.pem
        if let Ok(p) = std::env::var("BLOOM_S3_CA") {
            if let Ok(it) = <rustls_pki_types::CertificateDer as rustls_pki_types::pem::PemObject>::pem_file_iter(&p) {
                for c in it.flatten() {
                    let _ = roots.add(c);
                }
            }
        }
        let prov = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = rustls::ClientConfig::builder_with_provider(prov)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(cfg)
    };
    Ok(C.get_or_init(|| cfg).clone())
}

#[derive(Clone, Debug)]
pub struct Cfg {
    pub connect_timeout: Duration,
    /// total time of one attempt = base + len / min_rate
    pub base_timeout: Duration,
    pub min_rate: u64,
    pub attempts: u32,
    /// no new attempt after this long since the first
    pub deadline: Duration,
    pub backoff: Vec<u64>,
    /// a GET not finished after this long is repeated on a second connection (0 = never)
    pub hedge: Duration,
    pub max_idle_per_host: usize,
    /// a hedged request (both copies together) gives up after this long: the caller falls back (inline write / plain Read)
    pub hard: Duration,
}
impl Default for Cfg {
    fn default() -> Cfg {
        Cfg {
            connect_timeout: Duration::from_secs(5),
            base_timeout: Duration::from_secs(10),
            min_rate: 2 << 20,
            attempts: 5,
            deadline: Duration::from_secs(60),
            backoff: vec![200, 500, 1000, 2000, 4000],
            hedge: Duration::ZERO,
            max_idle_per_host: 16,
            hard: Duration::from_secs(20),
        }
    }
}
impl Cfg {
    /// the mount's settings: from_env, plus a default hedge of 1.5 s (the object store can show an intermittent multi-second time to first byte; a duplicate request of a
    /// content-addressed object is harmless). BLOOM_DIRECT_HEDGE_MS=0 turns it off.
    pub fn for_client() -> Cfg {
        let mut c = Cfg::from_env();
        if std::env::var_os("BLOOM_DIRECT_HEDGE_MS").is_none() && std::env::var_os("BLOOM_CHUNKS_HEDGE_MS").is_none() {
            c.hedge = Duration::from_millis(1500);
        }
        c.deadline = c.deadline.min(c.hard);
        c
    }
    pub fn from_env() -> Cfg {
        let mut c = Cfg::default();
        let n = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<u64>().ok());
        if let Some(v) = n("BLOOM_DIRECT_ATTEMPTS") {
            c.attempts = v.clamp(1, 20) as u32;
        }
        if let Some(v) = n("BLOOM_DIRECT_DEADLINE_S") {
            c.deadline = Duration::from_secs(v);
        }
        if let Some(v) = n("BLOOM_DIRECT_HEDGE_MS").or(n("BLOOM_CHUNKS_HEDGE_MS")) {
            c.hedge = Duration::from_millis(v);
        }
        if let Some(v) = n("BLOOM_CHUNKS_TIMEOUT_MS") {
            c.hard = Duration::from_millis(v);
        }
        if let Some(v) = n("BLOOM_DIRECT_BACKOFF_MS") {
            c.backoff = vec![v, v * 2, v * 4, v * 8, v * 16];
        }
        c
    }
}

thread_local! { /// set on the thread of a hedge copy: its requests open a NEW connection instead of taking an idle pooled one (a stall tied to one connection is then not shared)
static FRESH_CONN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
/// BLOOM_DIRECT_TRACE=1: every failed attempt (kind, message with the URL redacted, time since the first attempt) on stderr
fn trace_fail(op: &str, attempt: u32, t0: Instant, e: &DErr) {
    if std::env::var_os("BLOOM_DIRECT_TRACE").is_some() {
        eprintln!(
            "direct: {op} attempt {attempt} failed after {:.2} s: {e}",
            t0.elapsed().as_secs_f64()
        );
    }
}
#[derive(Default)]
pub struct Stats {
    pub requests: AtomicU64,
    pub retries: AtomicU64,
    pub resumes: AtomicU64,
    pub hedges: AtomicU64,
    pub expired: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    pub reused: AtomicU64,
    pub connects: AtomicU64,
    pub corrupt: AtomicU64,
    /// hedged requests whose SECOND copy answered first / that hit the hard timeout
    pub hedge_wins: AtomicU64,
    pub timeouts: AtomicU64,
    /// latency in ms of every hedged PUT / GET as the caller saw it (capped at the last 50,000)
    pub lat_put: Mutex<Vec<f32>>,
    pub lat_get: Mutex<Vec<f32>>,
}
pub fn pct(v: &[f32], p: f64) -> f32 {
    if v.is_empty() {
        return 0.0;
    }
    let mut x = v.to_vec();
    x.sort_by(|a, b| a.total_cmp(b));
    x[((x.len() as f64 - 1.0) * p).round() as usize]
}
fn lat_str(v: &Mutex<Vec<f32>>) -> String {
    let v = v.lock().unpoison();
    if v.is_empty() {
        return "-".into();
    }
    format!(
        "{}/{:.0}/{:.0}/{:.0}/{:.0}/{:.0}",
        v.len(),
        pct(&v, 0.5),
        pct(&v, 0.95),
        pct(&v, 0.99),
        pct(&v, 0.999),
        pct(&v, 1.0)
    )
}
fn lat_push(v: &Mutex<Vec<f32>>, ms: f32) {
    let mut g = v.lock().unpoison();
    if g.len() >= 50_000 {
        g.remove(0);
    }
    g.push(ms);
}
impl Stats {
    /// "n/p50/p95/p99/p999/max" in ms for PUT and GET
    pub fn lat_line(&self) -> String {
        format!(
            "put_ms(n/p50/p95/p99/p999/max)={} get_ms={}",
            lat_str(&self.lat_put),
            lat_str(&self.lat_get)
        )
    }
    pub fn line(&self) -> String {
        format!(
            "requests {} retries {} resumes {} hedges {} expired {} corrupt {} connects {} reused {} up {} B down {} B",
            self.requests.load(Relaxed),
            self.retries.load(Relaxed),
            self.resumes.load(Relaxed),
            self.hedges.load(Relaxed),
            self.expired.load(Relaxed),
            self.corrupt.load(Relaxed),
            self.connects.load(Relaxed),
            self.reused.load(Relaxed),
            self.bytes_up.load(Relaxed),
            self.bytes_down.load(Relaxed)
        )
    }
}

pub struct Transport {
    pub cfg: Cfg,
    pool: Mutex<HashMap<(bool, String, u16), Vec<Conn>>>,
    pub st: Stats,
}

/// what one HTTP exchange returned; `body` is filled even when the exchange failed half way (that is what resume uses)
struct Resp {
    status: u16,
    headers: Vec<(String, String)>,
}
fn hdr<'a>(h: &'a [(String, String)], k: &str) -> Option<&'a str> {
    h.iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(k))
        .map(|(_, v)| v.as_str())
}

#[derive(Clone, Copy, Debug)]
enum Range {
    Closed(u64, u64),
    From(u64),
}

impl Transport {
    pub fn new(cfg: Cfg) -> Transport {
        Transport {
            cfg,
            pool: Mutex::new(HashMap::new()),
            st: Stats::default(),
        }
    }

    fn connect(&self, u: &Url) -> Result<Conn, DErr> {
        let addrs: Vec<_> = (u.host.as_str(), u.port)
            .to_socket_addrs()
            .map_err(|e| derr(Kind::Transient, format!("resolve {}: {e}", u.host)))?
            .collect();
        let mut last = None;
        for a in addrs {
            match TcpStream::connect_timeout(&a, self.cfg.connect_timeout) {
                Ok(tcp) => {
                    let _ = tcp.set_nodelay(true);
                    self.st.connects.fetch_add(1, Relaxed);
                    let t2 = tcp.try_clone().map_err(|e| derr(Kind::Transient, e.to_string()))?;
                    if u.tls {
                        let name = rustls::pki_types::ServerName::try_from(u.host.clone())
                            .map_err(|_| derr(Kind::Permanent, "bad tls server name"))?;
                        let cc = tls_cfg()
                            .and_then(|c| rustls::ClientConnection::new(c, name))
                            .map_err(|e| derr(Kind::Permanent, format!("tls: {e}")))?;
                        return Ok(Conn {
                            io: Box::new(rustls::StreamOwned::new(cc, tcp)),
                            tcp: t2,
                        });
                    }
                    return Ok(Conn {
                        io: Box::new(tcp),
                        tcp: t2,
                    });
                }
                Err(e) => last = Some(e),
            }
        }
        Err(derr(
            Kind::Transient,
            format!(
                "connect {}:{}: {}",
                u.host,
                u.port,
                last.map_or("no address".to_string(), |e| e.to_string())
            ),
        ))
    }
    fn take(&self, u: &Url) -> Option<Conn> {
        if FRESH_CONN.with(|f| f.get()) {
            return None;
        }
        self.take_pooled(u)
    }
    fn take_pooled(&self, u: &Url) -> Option<Conn> {
        self.pool
            .lock()
            .unpoison()
            .get_mut(&(u.tls, u.host.clone(), u.port))
            .and_then(|v| v.pop())
    }
    fn give(&self, u: &Url, c: Conn) {
        let mut g = self.pool.lock().unpoison();
        let v = g.entry((u.tls, u.host.clone(), u.port)).or_default();
        if v.len() < self.cfg.max_idle_per_host {
            v.push(c);
        }
    }

    /// ONE HTTP exchange (no retry). A pooled connection that turns out stale (nothing read at all) is replaced once, silently.
    fn exchange(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: &[u8],
        range: Option<Range>,
        want: Option<u64>,
        out: &mut Vec<u8>,
        timeout: Duration,
    ) -> Result<Resp, DErr> {
        let u = parse_url(url)?;
        self.st.requests.fetch_add(1, Relaxed);
        let mut fresh = false;
        loop {
            let t_start = Instant::now();
            let (mut c, was_pooled) = match self.take(&u) {
                Some(c) => {
                    self.st.reused.fetch_add(1, Relaxed);
                    (c, true)
                }
                None => (self.connect(&u)?, false),
            };
            let _ = fresh;
            let _ = c.tcp.set_read_timeout(Some(timeout));
            let _ = c.tcp.set_write_timeout(Some(timeout));
            let mut req = format!(
                "{method} {} HTTP/1.1\r\nHost: {}{}\r\n",
                u.target,
                u.host,
                if (u.tls && u.port != 443) || (!u.tls && u.port != 80) {
                    format!(":{}", u.port)
                } else {
                    String::new()
                }
            );
            let mut has_cl = false;
            for (k, v) in headers {
                if k.eq_ignore_ascii_case("host") || k.contains(['\r', '\n', ':']) || v.contains(['\r', '\n']) {
                    continue;
                }
                if k.eq_ignore_ascii_case("content-length") {
                    has_cl = true;
                }
                req.push_str(&format!("{k}: {v}\r\n"));
            }
            if method == "PUT" && !has_cl {
                req.push_str(&format!("Content-Length: {}\r\n", body.len()));
            }
            match range {
                Some(Range::Closed(a, b)) => req.push_str(&format!("Range: bytes={a}-{b}\r\n")),
                Some(Range::From(a)) => req.push_str(&format!("Range: bytes={a}-\r\n")),
                None => {}
            }
            req.push_str("Accept-Encoding: identity\r\n\r\n");
            out.clear();
            let t_conn = t_start.elapsed();
            let mut t_wr = Duration::ZERO;
            let r = (|| -> io::Result<(Resp, bool)> {
                c.io.write_all(req.as_bytes())?;
                if !body.is_empty() {
                    c.io.write_all(body)?;
                }
                c.io.flush()?;
                t_wr = t_start.elapsed();
                read_response(&mut *c.io, method, range, want, out)
            })();
            if std::env::var("BLOOM_DIRECT_TRACE").map_or(false, |v| {
                v == "2" || (v == "1" && t_start.elapsed() > Duration::from_secs(2))
            }) {
                eprintln!(
                    "direct: {method} {} pooled={was_pooled} connect={:.0}ms sent={:.0}ms done={:.0}ms ok={}",
                    redact(url),
                    t_conn.as_secs_f64() * 1e3,
                    t_wr.as_secs_f64() * 1e3,
                    t_start.elapsed().as_secs_f64() * 1e3,
                    r.is_ok()
                );
            }
            match r {
                Ok((resp, keep)) => {
                    if keep {
                        self.give(&u, c);
                    }
                    return Ok(resp);
                }
                Err(e)
                    if was_pooled
                        && out.is_empty()
                        && !fresh
                        && matches!(
                            e.kind(),
                            io::ErrorKind::UnexpectedEof
                                | io::ErrorKind::BrokenPipe
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                        ) =>
                {
                    fresh = true;
                    continue;
                }
                Err(e) => return Err(derr(Kind::Transient, format!("{method} {}: {}", redact(url), e))),
            }
        }
    }

    fn timeout_for(&self, len: u64) -> Duration {
        self.cfg.base_timeout + Duration::from_secs(len / self.cfg.min_rate.max(1))
    }
    fn backoff(&self, n: u32) {
        let base = *self
            .cfg
            .backoff
            .get(n as usize)
            .or(self.cfg.backoff.last())
            .unwrap_or(&200);
        let j = jitter(base);
        std::thread::sleep(Duration::from_millis(j));
    }

    /// PUT `data` to a presigned URL with the headers the server gave (verbatim). Retries Transient failures; Expired/Permanent return at once.
    pub fn put(&self, url: &str, headers: &[(String, String)], data: &[u8]) -> Result<(), DErr> {
        let t0 = Instant::now();
        let mut sink = Vec::new();
        let mut last = derr(Kind::Transient, "no attempt");
        for n in 0..self.cfg.attempts {
            if n > 0 {
                if t0.elapsed() > self.cfg.deadline {
                    break;
                }
                self.st.retries.fetch_add(1, Relaxed);
                self.backoff(n - 1);
            }
            match self.exchange(
                "PUT",
                url,
                headers,
                data,
                None,
                None,
                &mut sink,
                self.timeout_for(data.len() as u64),
            ) {
                Ok(r) if (200..300).contains(&r.status) => {
                    self.st.bytes_up.fetch_add(data.len() as u64, Relaxed);
                    return Ok(());
                }
                Ok(r) => {
                    let e = self.classify(&r, &sink, url);
                    trace_fail("PUT", n, t0, &e);
                    if e.kind != Kind::Transient {
                        return Err(e);
                    }
                    last = e;
                }
                Err(e) => {
                    trace_fail("PUT", n, t0, &e);
                    if e.kind != Kind::Transient {
                        return Err(e);
                    }
                    last = e;
                }
            }
        }
        Err(last)
    }

    fn classify(&self, r: &Resp, body: &[u8], url: &str) -> DErr {
        let txt = String::from_utf8_lossy(&body[..body.len().min(512)]).to_string();
        match r.status {
            403 if txt.contains("Expired") || txt.contains("RequestTimeTooSkewed") || txt.contains("expired") => {
                self.st.expired.fetch_add(1, Relaxed);
                derr(
                    Kind::Expired,
                    format!("{}: HTTP 403 (url expired or clock skew)", redact(url)),
                )
            }
            404 => derr(Kind::NotFound, format!("{}: HTTP 404", redact(url))),
            408 | 429 | 500 | 502 | 503 | 504 => derr(Kind::Transient, format!("{}: HTTP {}", redact(url), r.status)),
            s => derr(
                Kind::Permanent,
                format!(
                    "{}: HTTP {} {}",
                    redact(url),
                    s,
                    txt.chars().filter(|c| !c.is_control()).take(120).collect::<String>()
                ),
            ),
        }
    }

    /// GET bytes `[off, off+len)` of the object (`len` 0 = the whole object). A body cut half way is RESUMED with `Range: bytes=n-` (same attempt budget).
    /// A server that ignores Range (200 for a ranged request) is tolerated: the wanted slice is cut out of the stream.
    pub fn get(&self, url: &str, headers: &[(String, String)], off: u64, len: u64) -> Result<Vec<u8>, DErr> {
        let t0 = Instant::now();
        let mut got: Vec<u8> = Vec::new();
        let mut last = derr(Kind::Transient, "no attempt");
        let mut chunk = Vec::new();
        for n in 0..self.cfg.attempts {
            if n > 0 {
                if t0.elapsed() > self.cfg.deadline {
                    break;
                }
                self.st.retries.fetch_add(1, Relaxed);
                self.backoff(n - 1);
            }
            let start = off + got.len() as u64;
            let range = if len > 0 {
                if got.len() as u64 >= len {
                    return Ok(got);
                }
                Some(Range::Closed(start, off + len - 1))
            } else if start > 0 {
                Some(Range::From(start))
            } else {
                None
            };
            let want = if len > 0 { Some(len - got.len() as u64) } else { None };
            if !got.is_empty() {
                self.st.resumes.fetch_add(1, Relaxed);
            }
            let tmo = self.timeout_for(want.unwrap_or(8 << 20));
            let res = self.exchange("GET", url, headers, &[], range, want, &mut chunk, tmo);
            match res {
                Ok(r) if r.status == 200 || r.status == 206 => {
                    got.extend_from_slice(&chunk);
                    if len > 0 && got.len() as u64 == len {
                        self.st.bytes_down.fetch_add(len, Relaxed);
                        return Ok(got);
                    }
                    if len == 0 {
                        let cl = hdr(&r.headers, "content-length").and_then(|v| v.parse::<usize>().ok());
                        if cl.map_or(true, |c| chunk.len() >= c) {
                            self.st.bytes_down.fetch_add(got.len() as u64, Relaxed);
                            return Ok(got);
                        }
                    }
                    last = derr(
                        Kind::Transient,
                        format!(
                            "{}: short body ({} of {} B)",
                            redact(url),
                            got.len(),
                            if len > 0 { len } else { 0 }
                        ),
                    );
                }
                Ok(r) => {
                    let e = self.classify(&r, &chunk, url);
                    if e.kind != Kind::Transient {
                        return Err(e);
                    }
                    last = e;
                }
                Err(e) => {
                    got.extend_from_slice(&chunk);
                    if e.kind != Kind::Transient {
                        return Err(e);
                    }
                    last = e;
                }
            }
        }
        Err(last)
    }

    /// Run `f` (one whole request incl. its own retries); when it has not answered after `cfg.hedge` run it a second time on another connection and take the first
    /// success, never waiting longer than `cfg.hard` in total (then Transient "timeout": the caller falls back). The loser finishes in the background and is dropped.
    /// hedge 0 = no second copy (but the hard timeout still applies when `cfg.hard` > 0 and the call is run on a helper thread).
    fn hedged<T: Send + 'static>(
        &self,
        lat: &Mutex<Vec<f32>>,
        what: &str,
        f: Arc<dyn Fn() -> Result<T, DErr> + Send + Sync>,
    ) -> Result<T, DErr> {
        let t0 = Instant::now();
        let done = |r: Result<T, DErr>| {
            lat_push(lat, t0.elapsed().as_secs_f64() as f32 * 1000.0);
            r
        };
        let hedge_after = if self.cfg.hedge.is_zero() {
            Duration::from_secs(86_400)
        } else {
            self.cfg.hedge
        }; // 0 = never hedge, but the hard timeout still applies
        let (tx, rx) = std::sync::mpsc::channel::<(u8, Result<T, DErr>)>();
        let spawn = |id: u8, tx: std::sync::mpsc::Sender<(u8, Result<T, DErr>)>| {
            let f = f.clone();
            std::thread::spawn(move || {
                if id == 1 {
                    FRESH_CONN.with(|c| c.set(true));
                }
                let _ = tx.send((id, f()));
            });
        };
        spawn(0, tx.clone());
        let (mut pending, mut first_err) = (1, None);
        let hard_end = t0 + self.cfg.hard.max(self.cfg.hedge);
        match rx.recv_timeout(hedge_after.min(self.cfg.hard.max(Duration::from_millis(1)))) {
            Ok((_, Ok(v))) => return done(Ok(v)),
            Ok((_, Err(e))) => {
                first_err = Some(e);
                pending = 0;
            }
            Err(_) => {}
        }
        if !self.cfg.hedge.is_zero() && pending > 0 {
            self.st.hedges.fetch_add(1, Relaxed);
            spawn(1, tx);
            pending += 1;
        }
        while pending > 0 {
            let left = hard_end.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok((id, Ok(v))) => {
                    if id == 1 {
                        self.st.hedge_wins.fetch_add(1, Relaxed);
                    }
                    return done(Ok(v));
                }
                Ok((_, Err(e))) => {
                    pending -= 1;
                    first_err.get_or_insert(e);
                }
                Err(_) => {
                    self.st.timeouts.fetch_add(1, Relaxed);
                    return done(Err(derr(
                        Kind::Transient,
                        format!("{what}: no answer within {} s (hedged)", self.cfg.hard.as_secs()),
                    )));
                }
            }
        }
        done(Err(
            first_err.unwrap_or_else(|| derr(Kind::Transient, format!("{what}: no answer")))
        ))
    }
    /// `put` hedged (same presigned URL, same bytes: harmless, the key is content addressed).
    pub fn put_hedged(self: &Arc<Self>, url: &str, headers: &[(String, String)], data: &[u8]) -> Result<(), DErr> {
        let (t, u, h, b) = (self.clone(), url.to_string(), headers.to_vec(), Arc::new(data.to_vec()));
        self.hedged(&self.st.lat_put, "PUT", Arc::new(move || t.put(&u, &h, &b)))
    }
    /// `get`, hedged like `put_hedged` (a GET is safe to repeat).
    pub fn get_hedged(
        self: &Arc<Self>,
        url: &str,
        headers: &[(String, String)],
        off: u64,
        len: u64,
    ) -> Result<Vec<u8>, DErr> {
        let (t, u, h) = (self.clone(), url.to_string(), headers.to_vec());
        self.hedged(&self.st.lat_get, "GET", Arc::new(move || t.get(&u, &h, off, len)))
    }

    /// GET + verification. `crcs`: one CRC32C per `chunk` bytes of the returned range (may be empty); `sha`: expected SHA-256 of the WHOLE returned range
    /// (pass it only for a whole-object download). On a mismatch ONE fresh download is tried (a flaky path), then Corrupt.
    pub fn get_verified(
        self: &Arc<Self>,
        url: &str,
        headers: &[(String, String)],
        off: u64,
        len: u64,
        chunk: usize,
        crcs: &[u32],
        sha: Option<&[u8]>,
    ) -> Result<Vec<u8>, DErr> {
        let mut last = None;
        for _ in 0..2 {
            let b = self.get_hedged(url, headers, off, len)?;
            match verify(&b, chunk, crcs, sha) {
                Ok(()) => return Ok(b),
                Err(m) => {
                    self.st.corrupt.fetch_add(1, Relaxed);
                    last = Some(derr(Kind::Corrupt, format!("{}: {m}", redact(url))));
                }
            }
        }
        Err(last.unwrap_or_else(|| derr(Kind::Corrupt, format!("{}: verification failed", redact(url)))))
    }
}

pub fn verify(b: &[u8], chunk: usize, crcs: &[u32], sha: Option<&[u8]>) -> Result<(), String> {
    if !crcs.is_empty() {
        if chunk == 0 {
            return Err("crc check without a chunk size".into());
        }
        let n = (b.len() + chunk - 1) / chunk;
        if n != crcs.len() {
            return Err(format!("{} chunk slices but {} crc32c values", n, crcs.len()));
        }
        for (i, s) in b.chunks(chunk).enumerate() {
            if crc32c(s) != crcs[i] {
                return Err(format!("crc32c mismatch in chunk slice {i}"));
            }
        }
    }
    if let Some(h) = sha {
        if h.len() != 32 || sha256(b)[..] != *h {
            return Err("sha256 mismatch".into());
        }
    }
    Ok(())
}

fn jitter(base: u64) -> u64 {
    static S: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let mut x = S.fetch_add(0x9E37_79B9_7F4A_7C15, Relaxed)
        ^ std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.subsec_nanos() as u64);
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    base / 2 + x % (base / 2 + 1) // "full jitter" within [base/2, base]
}

// ------------------------------------------------------------------------------------------------ HTTP/1.1 response reader
fn read_response(
    io: &mut dyn Rw,
    method: &str,
    range: Option<Range>,
    want: Option<u64>,
    out: &mut Vec<u8>,
) -> io::Result<(Resp, bool)> {
    let mut head = Vec::with_capacity(512);
    let mut b = [0u8; 1];
    // the head is read byte by byte only up to the blank line (no read-ahead: leftover bytes would poison a pooled connection)
    loop {
        match io.read(&mut b)? {
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before the response head",
                ));
            }
            _ => head.push(b[0]),
        }
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
        if head.len() > 64 << 10 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "response head too large"));
        }
    }
    let txt = String::from_utf8_lossy(&head).to_string();
    let mut lines = txt.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status: u16 = status_line
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad status line"))?;
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| {
            l.split_once(':')
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    let mut keep = !hdr(&headers, "connection").map_or(false, |v| v.eq_ignore_ascii_case("close"))
        && status_line.starts_with("HTTP/1.1");
    let chunked = hdr(&headers, "transfer-encoding").map_or(false, |v| v.to_ascii_lowercase().contains("chunked"));
    let cl = hdr(&headers, "content-length").and_then(|v| v.parse::<u64>().ok());
    if method == "HEAD" || status == 204 || status == 304 || (100..200).contains(&status) {
        return Ok((Resp { status, headers }, keep));
    }
    // a server that ignored Range answers 200 with the whole object: skip to the wanted start, keep only what is wanted
    let (skip, cap) = match (status, range) {
        (200, Some(Range::Closed(a, _))) | (200, Some(Range::From(a))) => (a, want),
        _ => (0, None),
    };
    let ok = (200..300).contains(&status);
    let mut seen = 0u64;
    let mut push = |data: &[u8], out: &mut Vec<u8>| -> bool {
        // returns true when enough has been collected (only possible with `cap`)
        let mut d = data;
        if seen < skip {
            let drop = (skip - seen).min(d.len() as u64) as usize;
            d = &d[drop..];
            seen += drop as u64;
        }
        if ok || out.len() < 4096 {
            match cap {
                Some(c) => {
                    let room = c.saturating_sub(out.len() as u64) as usize;
                    out.extend_from_slice(&d[..d.len().min(room)]);
                    seen += d.len() as u64;
                    return out.len() as u64 >= c;
                }
                None => out.extend_from_slice(d),
            }
        }
        seen += d.len() as u64;
        false
    };
    let mut buf = vec![0u8; 64 << 10];
    if chunked {
        loop {
            let mut line = Vec::new();
            loop {
                match io.read(&mut b)? {
                    0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                    _ => line.push(b[0]),
                }
                if line.ends_with(b"\r\n") {
                    break;
                }
                if line.len() > 1024 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
            }
            let sz = u64::from_str_radix(
                String::from_utf8_lossy(&line).split(';').next().unwrap_or("").trim(),
                16,
            )
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad chunk size"))?;
            if sz == 0 {
                // trailers
                loop {
                    let mut l = Vec::new();
                    loop {
                        match io.read(&mut b)? {
                            0 => break,
                            _ => l.push(b[0]),
                        }
                        if l.ends_with(b"\r\n") {
                            break;
                        }
                    }
                    if l.len() <= 2 {
                        break;
                    }
                }
                break;
            }
            let mut left = sz;
            while left > 0 {
                let m = (left as usize).min(buf.len());
                let n = io.read(&mut buf[..m])?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                left -= n as u64;
                if push(&buf[..n], out) {
                    keep = false;
                }
            }
            let mut crlf = [0u8; 2];
            io.read_exact(&mut crlf)?;
        }
    } else if let Some(mut left) = cl {
        while left > 0 {
            let m = (left as usize).min(buf.len());
            let n = io.read(&mut buf[..m])?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            left -= n as u64;
            if push(&buf[..n], out) && left > 0 {
                keep = false;
                break;
            } // enough, the rest is dropped with the connection
        }
    } else {
        keep = false;
        loop {
            let n = io.read(&mut buf)?;
            if n == 0 {
                break;
            }
            if push(&buf[..n], out) {
                break;
            }
        }
    }
    Ok((Resp { status, headers }, keep))
}

// ------------------------------------------------------------------------------------------------ byte budget + parallel windows
/// Soft cap on the bytes held by transfers in flight (stream.rs / prefetch.rs semantics: scheduling waits above the cap, but a transfer is always
/// admitted when nothing else is in flight, so one oversized item can never deadlock).
pub struct MemGate {
    cap: u64,
    used: Mutex<u64>,
    cv: Condvar,
}
impl MemGate {
    pub fn new(cap: u64) -> MemGate {
        MemGate {
            cap,
            used: Mutex::new(0),
            cv: Condvar::new(),
        }
    }
    pub fn acquire(&self, n: u64) {
        let mut u = self.used.lock().unpoison();
        while *u > 0 && *u + n > self.cap {
            u = self.cv.wait(u).unpoison();
        }
        *u += n;
    }
    pub fn release(&self, n: u64) {
        let mut u = self.used.lock().unpoison();
        *u = u.saturating_sub(n);
        self.cv.notify_all();
    }
    pub fn in_use(&self) -> u64 {
        *self.used.lock().unpoison()
    }
}

/// run `f` over `items` with at most `par` threads (the calling thread is one of them); results in input order.
/// A helper thread the system refuses to start is simply not there: the others, at least the caller, do its share.
pub fn par_map<T: Send, R: Send>(items: Vec<T>, par: usize, f: impl Fn(usize, T) -> R + Sync) -> Vec<R> {
    let n = items.len();
    let q = Mutex::new(items.into_iter().enumerate().collect::<std::collections::VecDeque<_>>());
    let work = || {
        let mut out = Vec::new();
        loop {
            let job = q.lock().unpoison().pop_front();
            match job {
                Some((i, t)) => out.push((i, f(i, t))),
                None => break out,
            }
        }
    };
    let work = &work;
    let mut done: Vec<(usize, R)> = std::thread::scope(|s| {
        let helpers: Vec<_> = (1..par.clamp(1, n.max(1)))
            .filter_map(|_| {
                std::thread::Builder::new()
                    .name("bloom-xfer".into())
                    .spawn_scoped(s, move || work())
                    .ok()
            })
            .collect();
        let mut all = work();
        // a helper that panicked: re-raise its panic here (the bug is in `f`, reported by that thread)
        for h in helpers {
            match h.join() {
                Ok(v) => all.extend(v),
                Err(p) => std::panic::resume_unwind(p),
            }
        }
        all
    });
    done.sort_unstable_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, r)| r).collect()
}

pub struct PutJob<'a> {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub data: &'a [u8],
}
/// Upload a set of extents with a window of `par` parallel PUTs under the byte budget. Result per job, in order; a URL that expired is reported as
/// `Kind::Expired` so the caller can PrepareUpload again for exactly those.
pub fn put_all(t: &Transport, jobs: Vec<PutJob<'_>>, par: usize, gate: &MemGate) -> Vec<Result<(), DErr>> {
    par_map(jobs, par, |_, j| {
        gate.acquire(j.data.len() as u64);
        let r = t.put(&j.url, &j.headers, j.data);
        gate.release(j.data.len() as u64);
        r
    })
}
pub struct GetJob {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub off: u64,
    pub len: u64,
    pub chunk: usize,
    pub crcs: Vec<u32>,
    pub sha: Option<Vec<u8>>,
}
pub fn get_all(t: &Arc<Transport>, jobs: Vec<GetJob>, par: usize, gate: &MemGate) -> Vec<Result<Vec<u8>, DErr>> {
    par_map(jobs, par, |_, j| {
        gate.acquire(j.len.max(1));
        let r = t.get_verified(&j.url, &j.headers, j.off, j.len, j.chunk, &j.crcs, j.sha.as_deref());
        gate.release(j.len.max(1));
        r
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn par_map_keeps_input_order_for_any_width() {
        for par in [0, 1, 2, 7, 64] {
            let out = par_map((0..100u64).collect(), par, |i, t| {
                std::thread::sleep(std::time::Duration::from_micros((t * 37) % 200));
                (i, t * 2)
            });
            assert_eq!(
                out,
                (0..100u64).map(|t| (t as usize, t * 2)).collect::<Vec<_>>(),
                "par={par}"
            );
        }
        assert!(par_map(Vec::<u8>::new(), 4, |_, t| t).is_empty());
    }
    #[test]
    fn crc32c_known_vectors() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
    }
    #[test]
    fn sha256_known() {
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
    #[test]
    fn redact_hides_query_and_userinfo() {
        let r =
            redact("https://u:p@s3.example:443/bucket/vol/0123456789abcdef?X-Amz-Signature=SECRET&AWSAccessKeyId=KEY");
        assert!(
            !r.contains("SECRET")
                && !r.contains("KEY")
                && !r.contains("u:p")
                && r.contains("s3.example")
                && r.ends_with("89abcdef"),
            "{r}"
        );
    }
    #[test]
    fn url_parse() {
        let u = parse_url("http://127.0.0.1:9000/a/b?x=1").unwrap();
        assert_eq!((u.tls, u.port, u.target.as_str()), (false, 9000, "/a/b?x=1"));
        assert!(parse_url("ftp://x/").is_err());
        assert!(parse_url("http://a b/").is_err());
    }
    #[test]
    fn gate_never_deadlocks_on_oversized_item() {
        let g = MemGate::new(10);
        g.acquire(100);
        assert_eq!(g.in_use(), 100);
        g.release(100);
        assert_eq!(g.in_use(), 0);
    }
    #[test]
    fn verify_detects_flips() {
        let mut d = vec![7u8; 90];
        let crcs: Vec<u32> = d.chunks(30).map(crc32c).collect();
        let sha = sha256(&d);
        assert!(verify(&d, 30, &crcs, Some(&sha)).is_ok());
        d[45] ^= 1;
        assert!(verify(&d, 30, &crcs, None).unwrap_err().contains("slice 1"));
        assert!(verify(&d, 30, &[], Some(&sha)).is_err());
    }
}
