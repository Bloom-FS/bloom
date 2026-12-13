//! Chunk store implementations and presigning. The core owns the trait; this module owns everything with a network or a secret:
//!  * [`Presigner`]: SigV2 and SigV4 query-string presigning, computed locally (HMAC), plus the matching verifier used by the stand-in listener;
//!  * [`S3Store`]: HEAD / ranged GET / DELETE over presigned URLs with reqwest (path-style or virtual-host, a key prefix inside the bucket);
//!  * [`LocalStore`]: the `mem` and `dir` stand-ins plus a tiny HTTP listener that serves PUT / GET / HEAD / DELETE on the presigned URLs, so a client can run its whole probe
//!    without S3;
//!  * metrics (`bloomfs_chunkstore_*`) and the `BLOOMD_CHUNK_STORE` configuration.
//! Secrets: the access key id and secret come from the environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, mounted from a Kubernetes Secret) and are NEVER logged, printed
//! or put in an error: [`Secret`] has no Display and a redacted Debug. A presigned URL is a bearer: it is never logged either (callers log the bucket and the first 8 hex of a sha).
use crate::poison::MutexExt;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};

use bloom_fs_core::chunkstore::{ChunkStore, ObjMeta, Presigned, StoreError};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use ring::hmac;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// ------------------------------------------------------------------------------------------------ metrics
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OpResult {
    op: String,
    result: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OpOnly {
    op: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VolOnly {
    volume: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct MethodL {
    method: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultL {
    result: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ActionL {
    action: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EventL {
    event: String,
}
struct Cs {
    requests: Family<OpResult, Counter>,
    seconds: Family<OpOnly, Histogram>,
    presigned: Family<MethodL, Counter>,
    prepare: Family<ResultL, Counter>,
    prepare_bytes: Counter,
    vol_presigned_bytes: Family<VolOnly, Counter>,
    vol_committed_bytes: Family<VolOnly, Counter>,
    put_bytes: Counter,
    gc_leader: prometheus_client::metrics::gauge::Gauge,
    gc_cycles: Family<ResultL, Counter>,
    gc_objects: Family<ActionL, Counter>,
    gc_bytes_marked: Counter,
    branch_events: Family<EventL, Counter>,
    vol_dead: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_dead_layers: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_pending_layers: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_dead_branches: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_orphans: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_orphan_bytes: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
    vol_live: Family<VolOnly, prometheus_client::metrics::gauge::Gauge>,
}
static CS: LazyLock<Cs> = LazyLock::new(|| Cs {
    requests: Family::default(),
    seconds: Family::new_with_constructor(|| Histogram::new(exponential_buckets(0.005, 2.0, 12))),
    presigned: Family::default(),
    prepare: Family::default(),
    prepare_bytes: Counter::default(),
    vol_presigned_bytes: Family::default(),
    vol_committed_bytes: Family::default(),
    put_bytes: Counter::default(),
    gc_leader: Default::default(),
    gc_cycles: Family::default(),
    gc_objects: Family::default(),
    gc_bytes_marked: Counter::default(),
    branch_events: Family::default(),
    vol_dead: Family::default(),
    vol_dead_layers: Family::default(),
    vol_pending_layers: Family::default(),
    vol_dead_branches: Family::default(),
    vol_orphans: Family::default(),
    vol_orphan_bytes: Family::default(),
    vol_live: Family::default(),
});
/// Called once from the metrics registry constructor.
pub fn register(r: &mut Registry) {
    r.register("bloomfs_chunkstore_requests", "Chunk store requests made BY THE SERVER by op (head, head_attempt: one try of a retried HEAD, get, put, delete, list) and result (ok, missing, transient, permanent)", CS.requests.clone());
    r.register(
        "bloomfs_chunkstore_seconds",
        "Latency of chunk store requests made by the server, by op",
        CS.seconds.clone(),
    );
    r.register(
        "bloomfs_chunkstore_presigned",
        "Presigned URLs handed out, by HTTP method (PUT, GET)",
        CS.presigned.clone(),
    );
    r.register("bloomfs_chunkstore_prepare", "Upload extents by result: PrepareUpload (exists, to_upload, refused_quota, refused_cap, store_error) and CommitExtents (commit_applied, commit_missing: the object was not in the store)", CS.prepare.clone());
    r.register("bloomfs_chunkstore_presigned_bytes", "Bytes of extents presigned for upload per volume: the upper bound of what clients PUT to S3 through this server (a PUT is made by the client; an aborted or retried upload counts too)", CS.vol_presigned_bytes.clone());
    r.register("bloomfs_chunkstore_committed_bytes", "Bytes of extents committed (pointer rows written) per volume: presigned minus committed = uploaded but never referenced (aborted or retried uploads) plus extents superseded before commit", CS.vol_committed_bytes.clone());
    r.register("bloomfs_chunkstore_put_bytes", "Bytes PUT to the store BY THE SERVER (the spiller and repack; clients upload with presigned URLs, not counted here)", CS.put_bytes.clone());
    r.register(
        "bloomfs_gc_leader",
        "1 when THIS process holds the chunk-gc lease (the leader runs the collection cycles), 0 when it stands by",
        CS.gc_leader.clone(),
    );
    r.register("bloomfs_gc_cycles", "Collection cycles by result (ok, list_failed: the volumes could not be listed, abandoned: the lease was lost mid-cycle)", CS.gc_cycles.clone());
    r.register(
        "bloomfs_gc_objects",
        "Objects handled by the collector by action (marked, resurrected, deleted, failed, finished, volume_error)",
        CS.gc_objects.clone(),
    );
    r.register("bloomfs_chunkstore_dead_bytes_estimate", "Per volume: bytes of referenced objects that no pointer row references any more (object length minus the union of the referenced ranges; all layers, a conservative superset of the reachable set), refreshed by every GC cycle (dry-run too)", CS.vol_dead.clone());
    r.register("bloomfs_chunkstore_orphan_objects", "Per volume: objects in the bucket referenced by no pointer row (uploaded and never committed, or left behind by a reaped file), refreshed by every GC cycle", CS.vol_orphans.clone());
    r.register(
        "bloomfs_chunkstore_orphan_bytes",
        "Per volume: bytes of those orphan objects",
        CS.vol_orphan_bytes.clone(),
    );
    r.register(
        "bloomfs_chunkstore_live_bytes",
        "Per volume: bytes of referenced objects that are live (union of the referenced ranges)",
        CS.vol_live.clone(),
    );
    r.register("bloomfs_branch_gc_events", "Branch GC events (deleted, undeleted, refused: permission denied, refused_other, layers_killed, layers_swept, rows_swept)", CS.branch_events.clone());
    r.register("bloomfs_branch_gc_dead_layers", "Per volume: layers reachable from no root (collectable once seen dead in two consecutive sweeps), from the last sweep", CS.vol_dead_layers.clone());
    r.register(
        "bloomfs_branch_gc_pending_layers",
        "Per volume: killed layers whose content rows are still to be swept (DeadLayer rows)",
        CS.vol_pending_layers.clone(),
    );
    r.register(
        "bloomfs_branch_gc_dead_branches",
        "Per volume: soft-deleted branches (grace running or past), from the last sweep",
        CS.vol_dead_branches.clone(),
    );
    r.register(
        "bloomfs_gc_bytes_marked",
        "Bytes of the objects marked for deletion",
        CS.gc_bytes_marked.clone(),
    );
    r.register(
        "bloomfs_chunkstore_prepare_bytes",
        "Bytes of extents PrepareUpload presigned for upload",
        CS.prepare_bytes.clone(),
    );
}
pub fn count_presigned(method: &str) {
    CS.presigned.get_or_create(&MethodL { method: method.into() }).inc();
}
pub fn count_prepare(outcome: &str, n: u64) {
    CS.prepare.get_or_create(&ResultL { result: outcome.into() }).inc_by(n);
}
pub fn count_commit(outcome: &str, n: u64) {
    CS.prepare
        .get_or_create(&ResultL {
            result: format!("commit_{outcome}"),
        })
        .inc_by(n);
}
pub fn count_volume_presigned(vol: &str, n: u64) {
    CS.vol_presigned_bytes
        .get_or_create(&VolOnly { volume: vol.into() })
        .inc_by(n);
}
pub fn count_volume_committed(vol: &str, n: u64) {
    CS.vol_committed_bytes
        .get_or_create(&VolOnly { volume: vol.into() })
        .inc_by(n);
}
pub fn set_volume_liveness(vol: &str, live: u64, dead: u64, orphans: u64, orphan_bytes: u64) {
    let l = VolOnly { volume: vol.into() };
    CS.vol_live
        .get_or_create(&l)
        .set(i64::try_from(live).unwrap_or(i64::MAX));
    CS.vol_dead
        .get_or_create(&l)
        .set(i64::try_from(dead).unwrap_or(i64::MAX));
    CS.vol_orphans
        .get_or_create(&l)
        .set(i64::try_from(orphans).unwrap_or(i64::MAX));
    CS.vol_orphan_bytes
        .get_or_create(&l)
        .set(i64::try_from(orphan_bytes).unwrap_or(i64::MAX));
}
pub fn count_branch_event(kind: &str) {
    CS.branch_events.get_or_create(&EventL { event: kind.into() }).inc();
}
pub fn count_branch_events(kind: &str, n: u64) {
    if n > 0 {
        CS.branch_events.get_or_create(&EventL { event: kind.into() }).inc_by(n);
    }
}
pub fn set_branch_gc_gauges(vol: &str, dead_layers: usize, pending: usize, dead_branches: usize) {
    let l = VolOnly { volume: vol.into() };
    CS.vol_dead_layers.get_or_create(&l).set(dead_layers as i64);
    CS.vol_pending_layers.get_or_create(&l).set(pending as i64);
    CS.vol_dead_branches.get_or_create(&l).set(dead_branches as i64);
}
pub fn set_gc_leader(on: bool) {
    CS.gc_leader.set(i64::from(on));
}
pub fn count_gc_cycle(outcome: &str) {
    CS.gc_cycles.get_or_create(&ResultL { result: outcome.into() }).inc();
}
pub fn count_gc_objects(action: &str, n: u64) {
    if n > 0 {
        CS.gc_objects
            .get_or_create(&ActionL { action: action.into() })
            .inc_by(n);
    }
}
pub fn count_gc_bytes_marked(n: u64) {
    CS.gc_bytes_marked.inc_by(n);
}
pub fn count_prepare_bytes(n: u64) {
    CS.prepare_bytes.inc_by(n);
}
fn observe<T>(op: &str, t0: std::time::Instant, r: &Result<T, StoreError>, missing: bool) {
    let res = match r {
        Ok(_) if missing => "missing",
        Ok(_) => "ok",
        Err(StoreError::Transient(_)) => "transient",
        Err(StoreError::Permanent(_)) => "permanent",
    };
    CS.requests
        .get_or_create(&OpResult {
            op: op.into(),
            result: res.into(),
        })
        .inc();
    CS.seconds
        .get_or_create(&OpOnly { op: op.into() })
        .observe(t0.elapsed().as_secs_f64());
}

// ------------------------------------------------------------------------------------------------ secrets and time
/// A credential. No Display; Debug prints nothing.
#[derive(Clone)]
pub struct Secret(String);
impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

#[must_use]
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// (year, month, day, hour, minute, second) of a unix time in seconds (civil-from-days).
fn civil(secs: i64) -> (i64, i64, i64, i64, i64, i64) {
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 { y + 1 } else { y },
        m,
        d,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60,
    )
}
/// Inverse of the `YYYYMMDDTHHMMSSZ` form (V4 verification).
fn parse_amz_date(s: &str) -> Option<i64> {
    if s.len() != 16 || !s.ends_with('Z') || s.as_bytes()[8] != b'T' {
        return None;
    }
    let n = |a: usize, b: usize| s.get(a..b)?.parse::<i64>().ok();
    let (y, m, d, hh, mm, ss) = (n(0, 4)?, n(4, 6)?, n(6, 8)?, n(9, 11)?, n(11, 13)?, n(13, 15)?);
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hh * 3600 + mm * 60 + ss)
}

/// `2026-11-12T16:35:00.123Z` -> unix ms.
fn parse_iso_ms(s: &str) -> Option<i64> {
    let base = s.get(..19)?;
    let t = parse_amz_date(&format!(
        "{}{}{}T{}{}{}Z",
        base.get(0..4)?,
        base.get(5..7)?,
        base.get(8..10)?,
        base.get(11..13)?,
        base.get(14..16)?,
        base.get(17..19)?
    ))?;
    let frac: i64 = s.get(20..23).and_then(|f| f.parse().ok()).unwrap_or(0);
    Some(t * 1000 + frac)
}
/// The text between `<tag>` and `</tag>` starting at `from`: (text, index after the closing tag).
fn xml_tag<'a>(s: &'a str, tag: &str, from: usize) -> Option<(&'a str, usize)> {
    let (o, c) = (format!("<{tag}>"), format!("</{tag}>"));
    let a = s[from..].find(&o)? + from + o.len();
    let z = s[a..].find(&c)? + a;
    Some((&s[a..z], z + c.len()))
}
/// Parses one ListObjectsV2 page: (objects as (full key, size, last modified ms), next continuation token).
fn parse_list_page(xml: &str) -> (Vec<(String, u64, i64)>, Option<String>) {
    let mut out = Vec::new();
    let mut at = 0;
    while let Some((blk, next)) = xml_tag(xml, "Contents", at) {
        let key = xml_tag(blk, "Key", 0).map(|x| x.0.to_string());
        let size = xml_tag(blk, "Size", 0).and_then(|x| x.0.parse().ok());
        let lm = xml_tag(blk, "LastModified", 0).and_then(|x| parse_iso_ms(x.0));
        if let (Some(k), Some(sz)) = (key, size) {
            out.push((k, sz, lm.unwrap_or(0)));
        }
        at = next;
    }
    let token = if xml_tag(xml, "IsTruncated", 0).is_some_and(|x| x.0 == "true") {
        xml_tag(xml, "NextContinuationToken", 0).map(|x| x.0.to_string())
    } else {
        None
    };
    (out, token)
}

fn hex(b: &[u8]) -> String {
    bloom_fs_core::chunkstore::hex(b)
}
fn hmac256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), msg)
        .as_ref()
        .to_vec()
}
fn b64(b: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(b)
}
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut d = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        d |= usize::from(a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0));
    }
    d == 0
}
/// AWS URI encoding: unreserved characters stay, everything else is %XX (upper case); `/` stays when `keep_slash`.
fn uri_encode(s: &str, keep_slash: bool) -> String {
    let mut o = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'~') || (keep_slash && c == b'/') {
            o.push(c as char);
        } else {
            o.push_str(&format!("%{c:02X}"));
        }
    }
    o
}
fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut o = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 3 <= b.len() {
            if let Some(v) = s.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok()) {
                o.push(v);
                i += 3;
                continue;
            }
        }
        o.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&o).into_owned()
}

// ------------------------------------------------------------------------------------------------ presigning
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SigV {
    V2,
    V4,
}

const PUT_CONTENT_TYPE: &str = "application/octet-stream";

/// Signs query-string requests for one bucket of one endpoint. `prefix` is prepended to every key INSIDE the bucket (`chunks/` in production, `test/<run>/` in tests).
#[derive(Clone, Debug)]
pub struct Presigner {
    pub https: bool,
    pub host: String,
    pub base_path: String,
    pub bucket: String,
    pub region: String,
    pub prefix: String,
    pub path_style: bool,
    pub ver: SigV,
    pub sign_length: bool,
    key_id: String,
    secret: Secret,
}
impl Presigner {
    /// `endpoint`: `https://host[:port][/base]`.
    pub fn new(
        endpoint: &str,
        bucket: &str,
        region: &str,
        prefix: &str,
        path_style: bool,
        ver: SigV,
        sign_length: bool,
        key_id: String,
        secret: Secret,
    ) -> Result<Self, String> {
        let (https, rest) = if let Some(r) = endpoint.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = endpoint.strip_prefix("http://") {
            (false, r)
        } else {
            return Err("the endpoint must start with http:// or https://".into());
        };
        let (host, base) = match rest.split_once('/') {
            Some((h, b)) => (h.to_string(), format!("/{}", b.trim_end_matches('/'))),
            None => (rest.to_string(), String::new()),
        };
        if host.is_empty() || bucket.is_empty() || key_id.is_empty() || secret.0.is_empty() {
            return Err("endpoint, bucket and credentials are required".into());
        }
        let base_path = if base == "/" { String::new() } else { base };
        Ok(Self {
            https,
            host,
            base_path,
            bucket: bucket.into(),
            region: region.into(),
            prefix: prefix.into(),
            path_style,
            ver,
            sign_length,
            key_id,
            secret,
        })
    }
    /// (Host header value, URL path) of `key`.
    fn target(&self, key: &str) -> (String, String) {
        let full = format!("{}{key}", self.prefix);
        if self.path_style {
            (
                self.host.clone(),
                format!("{}/{}/{}", self.base_path, self.bucket, full),
            )
        } else {
            (
                format!("{}.{}", self.bucket, self.host),
                format!("{}/{}", self.base_path, full),
            )
        }
    }
    #[must_use]
    pub fn scheme(&self) -> &'static str {
        match self.ver {
            SigV::V2 => "s3-presigned-v2",
            SigV::V4 => "s3-presigned-v4",
        }
    }

    #[must_use]
    pub fn presign(&self, method: &str, key: &str, len: Option<u64>, ttl_s: u32, now_ms: i64) -> Presigned {
        let (host, path) = self.target(key);
        let now_s = now_ms.div_euclid(1000);
        let scheme = if self.https { "https" } else { "http" };
        let epath = uri_encode(&path, true);
        match self.ver {
            SigV::V2 => {
                let expires = now_s + i64::from(ttl_s);
                let ctype = if method == "PUT" { PUT_CONTENT_TYPE } else { "" };
                // resource: always "/bucket/key" (the bucket is part of the canonical resource in both styles)
                let resource = uri_encode(&format!("/{}/{}{key}", self.bucket, self.prefix), true);
                let sts = format!("{method}\n\n{ctype}\n{expires}\n{resource}");
                let sig = b64(hmac::sign(
                    &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, self.secret.0.as_bytes()),
                    sts.as_bytes(),
                )
                .as_ref());
                let url = format!(
                    "{scheme}://{host}{epath}?AWSAccessKeyId={}&Expires={expires}&Signature={}",
                    uri_encode(&self.key_id, false),
                    uri_encode(&sig, false)
                );
                let headers = if method == "PUT" {
                    vec![("Content-Type".to_string(), PUT_CONTENT_TYPE.to_string())]
                } else {
                    vec![]
                };
                Presigned {
                    url,
                    method: method.into(),
                    headers,
                    expires_unix_ms: expires * 1000,
                }
            }
            SigV::V4 => {
                let (y, mo, d, h, mi, s) = civil(now_s);
                let date8 = format!("{y:04}{mo:02}{d:02}");
                let date = format!("{date8}T{h:02}{mi:02}{s:02}Z");
                let signed_len = if self.sign_length { len } else { None };
                let signed_headers = if signed_len.is_some() {
                    "content-length;host"
                } else {
                    "host"
                };
                let cred = format!("{}/{date8}/{}/s3/aws4_request", self.key_id, self.region);
                let q = format!(
                    "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={}&X-Amz-Date={date}&X-Amz-Expires={ttl_s}&X-Amz-SignedHeaders={}",
                    uri_encode(&cred, false),
                    uri_encode(signed_headers, false)
                );
                let sig = self.v4_signature(method, &epath, &q, &host, signed_len, &date8, &date);
                let headers = signed_len
                    .map(|l| vec![("Content-Length".to_string(), l.to_string())])
                    .unwrap_or_default();
                Presigned {
                    url: format!("{scheme}://{host}{epath}?{q}&X-Amz-Signature={sig}"),
                    method: method.into(),
                    headers,
                    expires_unix_ms: (now_s + i64::from(ttl_s)) * 1000,
                }
            }
        }
    }

    /// A presigned GET of the bucket listing (ListObjectsV2) for the keys under `self.prefix + list_prefix`; `token` = the continuation token of the previous page.
    #[must_use]
    pub fn presign_list(&self, list_prefix: &str, token: Option<&str>, ttl_s: u32, now_ms: i64) -> String {
        let (host, path) = if self.path_style {
            (self.host.clone(), format!("{}/{}/", self.base_path, self.bucket))
        } else {
            (format!("{}.{}", self.bucket, self.host), format!("{}/", self.base_path))
        };
        let now_s = now_ms.div_euclid(1000);
        let scheme = if self.https { "https" } else { "http" };
        let epath = uri_encode(&path, true);
        let mut params: BTreeMap<String, String> = BTreeMap::new();
        params.insert("list-type".into(), "2".into());
        params.insert("max-keys".into(), "1000".into());
        params.insert("prefix".into(), format!("{}{list_prefix}", self.prefix));
        if let Some(t) = token {
            params.insert("continuation-token".into(), t.into());
        }
        let enc = |m: &BTreeMap<String, String>| {
            m.iter()
                .map(|(k, v)| format!("{}={}", uri_encode(k, false), uri_encode(v, false)))
                .collect::<Vec<_>>()
                .join("&")
        };
        match self.ver {
            SigV::V2 => {
                let expires = now_s + i64::from(ttl_s);
                let sts = format!("GET\n\n\n{expires}\n/{}/", self.bucket);
                let sig = b64(hmac::sign(
                    &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, self.secret.0.as_bytes()),
                    sts.as_bytes(),
                )
                .as_ref());
                format!(
                    "{scheme}://{host}{epath}?{}&AWSAccessKeyId={}&Expires={expires}&Signature={}",
                    enc(&params),
                    uri_encode(&self.key_id, false),
                    uri_encode(&sig, false)
                )
            }
            SigV::V4 => {
                let (y, mo, d, h, mi, sec) = civil(now_s);
                let date8 = format!("{y:04}{mo:02}{d:02}");
                let date = format!("{date8}T{h:02}{mi:02}{sec:02}Z");
                params.insert("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into());
                params.insert(
                    "X-Amz-Credential".into(),
                    format!("{}/{date8}/{}/s3/aws4_request", self.key_id, self.region),
                );
                params.insert("X-Amz-Date".into(), date.clone());
                params.insert("X-Amz-Expires".into(), ttl_s.to_string());
                params.insert("X-Amz-SignedHeaders".into(), "host".into());
                let q = enc(&params);
                let sig = self.v4_signature("GET", &epath, &q, &host, None, &date8, &date);
                format!("{scheme}://{host}{epath}?{q}&X-Amz-Signature={sig}")
            }
        }
    }

    /// `q` is the canonical (sorted, encoded) query WITHOUT the signature.
    fn v4_signature(
        &self,
        method: &str,
        epath: &str,
        q: &str,
        host: &str,
        signed_len: Option<u64>,
        date8: &str,
        date: &str,
    ) -> String {
        let (canon_headers, signed_headers) = match signed_len {
            Some(l) => (format!("content-length:{l}\nhost:{host}\n"), "content-length;host"),
            None => (format!("host:{host}\n"), "host"),
        };
        let canon = format!("{method}\n{epath}\n{q}\n{canon_headers}\n{signed_headers}\nUNSIGNED-PAYLOAD");
        let scope = format!("{date8}/{}/s3/aws4_request", self.region);
        let sts = format!(
            "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
            hex(ring::digest::digest(&ring::digest::SHA256, canon.as_bytes()).as_ref())
        );
        let k = hmac256(format!("AWS4{}", self.secret.0).as_bytes(), date8.as_bytes());
        let k = hmac256(&k, self.region.as_bytes());
        let k = hmac256(&k, b"s3");
        let k = hmac256(&k, b"aws4_request");
        hex(&hmac256(&k, sts.as_bytes()))
    }

    /// Verifies a presigned request received by the stand-in listener. `path`: the raw request path; `query`: the raw query; `hdr`: lower-case request headers.
    #[must_use]
    pub fn verify(&self, method: &str, path: &str, query: &str, hdr: &HashMap<String, String>, now_ms: i64) -> bool {
        let pairs: Vec<(String, String)> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| match p.split_once('=') {
                Some((k, v)) => (pct_decode(k), pct_decode(v)),
                None => (pct_decode(p), String::new()),
            })
            .collect();
        let get = |k: &str| pairs.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone());
        let now_s = now_ms.div_euclid(1000);
        // the object key the URL was signed for is recomputed from the path, never taken from the query
        let Some(key) = self.key_of_path(path) else {
            return false;
        };
        match self.ver {
            SigV::V2 => {
                let (Some(exp), Some(sig), Some(id)) = (get("Expires"), get("Signature"), get("AWSAccessKeyId")) else {
                    return false;
                };
                let Ok(exp_s) = exp.parse::<i64>() else { return false };
                if exp_s < now_s || id != self.key_id {
                    return false;
                }
                let ctype = if method == "PUT" {
                    hdr.get("content-type").cloned().unwrap_or_default()
                } else {
                    String::new()
                };
                let resource = uri_encode(&format!("/{}/{}{key}", self.bucket, self.prefix), true);
                let sts = format!("{method}\n\n{ctype}\n{exp_s}\n{resource}");
                let want = b64(hmac::sign(
                    &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, self.secret.0.as_bytes()),
                    sts.as_bytes(),
                )
                .as_ref());
                ct_eq(want.as_bytes(), sig.as_bytes())
            }
            SigV::V4 => {
                let (Some(sig), Some(date), Some(exp), Some(cred), Some(sh)) = (
                    get("X-Amz-Signature"),
                    get("X-Amz-Date"),
                    get("X-Amz-Expires"),
                    get("X-Amz-Credential"),
                    get("X-Amz-SignedHeaders"),
                ) else {
                    return false;
                };
                let (Some(t), Ok(exp_s)) = (parse_amz_date(&date), exp.parse::<i64>()) else {
                    return false;
                };
                if now_s > t + exp_s || now_s + 300 < t || !cred.starts_with(&format!("{}/", self.key_id)) {
                    return false;
                }
                let signed_len = if sh == "content-length;host" {
                    match hdr.get("content-length").and_then(|v| v.parse::<u64>().ok()) {
                        Some(l) => Some(l),
                        None => return false,
                    }
                } else if sh == "host" {
                    None
                } else {
                    return false;
                };
                let mut canon: BTreeMap<String, String> = BTreeMap::new();
                for (k, v) in &pairs {
                    if k != "X-Amz-Signature" {
                        canon.insert(k.clone(), v.clone());
                    }
                }
                let q = canon
                    .iter()
                    .map(|(k, v)| format!("{}={}", uri_encode(k, false), uri_encode(v, false)))
                    .collect::<Vec<_>>()
                    .join("&");
                let Some(host) = hdr.get("host") else { return false };
                let want = self.v4_signature(method, path, &q, host, signed_len, &date[..8], &date);
                ct_eq(want.as_bytes(), sig.as_bytes())
            }
        }
    }
    /// The store key (`<volume>/<hex>`) of a request path, `None` when the path is not exactly this bucket + prefix + a well formed key.
    fn key_of_path(&self, path: &str) -> Option<String> {
        let p = pct_decode(path);
        let p = p.strip_prefix(&self.base_path)?;
        let rest = if self.path_style {
            p.strip_prefix('/')?.strip_prefix(&self.bucket)?.strip_prefix('/')?
        } else {
            p.strip_prefix('/')?
        };
        let key = rest.strip_prefix(&self.prefix)?;
        let (vol, h) = key.split_once('/')?;
        let ok = !vol.is_empty()
            && vol.len() <= 64
            && vol.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
            && h.len() == 64
            && h.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase());
        ok.then(|| key.to_string())
    }
}

/// (object key, pointer) of one chunk stored as its own object.
fn make_ref(volume: &str, data: &[u8]) -> Option<(String, bloom_fs_core::model::ObjRef)> {
    let sha = ring::digest::digest(&ring::digest::SHA256, data).as_ref().to_vec();
    let key = bloom_fs_core::chunkstore::object_key(volume, &sha)?;
    let n = i32::try_from(data.len()).ok()?;
    Some((
        key,
        bloom_fs_core::model::ObjRef {
            sha256: sha,
            obj_len: n,
            off: 0,
            len: n,
            crc32c: bloom_fs_core::chunkstore::crc32c(data) as i32,
        },
    ))
}

// ------------------------------------------------------------------------------------------------ S3
/// `public`: when set, the URLs handed to CLIENTS (`presign`) are signed for this endpoint (the host the client connects to), while the server's own HEAD/GET/DELETE/list use `p`.
pub struct S3Store {
    p: Presigner,
    public: Option<Presigner>,
    http: reqwest::Client,
}
impl S3Store {
    pub fn new(p: Presigner, public: Option<Presigner>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(20))
            .pool_max_idle_per_host(8)
            .build()
            .map_err(|e| format!("http client: {e}"))?;
        Ok(Self { p, public, http })
    }
    /// The error text with the (signed, bearer) URL removed.
    fn text(e: &reqwest::Error) -> String {
        let mut s = e.to_string();
        if let Some(u) = e.url() {
            s = s.replace(u.as_str(), "<url>");
        }
        s
    }
    fn map_err(e: &reqwest::Error) -> StoreError {
        if e.is_timeout() || e.is_connect() || e.is_request() || e.is_body() {
            StoreError::Transient(Self::text(e))
        } else {
            StoreError::Permanent(Self::text(e))
        }
    }
    /// Appends the S3 error `<Code>` of an XML error body (a code like SignatureDoesNotMatch carries no secret) to the error.
    fn with_code(e: StoreError, body: Option<String>) -> StoreError {
        let code = body.as_deref().and_then(|b| {
            let a = b.find("<Code>")? + 6;
            let z = b[a..].find("</Code>")?;
            Some(b[a..a + z].chars().take(64).collect::<String>())
        });
        match (e, code) {
            (StoreError::Transient(m), Some(c)) => StoreError::Transient(format!("{m} code={c}")),
            (StoreError::Permanent(m), Some(c)) => StoreError::Permanent(format!("{m} code={c}")),
            (e, None) => e,
        }
    }
    /// 403 is TRANSIENT: the server's own credentials work for nearly every request, so a 403 is a gateway / auth hiccup (or an eventual-consistency window), never a reason to refuse the client for good: the bounded retry
    /// runs, and after it the caller answers Unavailable + x-retryable (a genuinely broken credential then shows as a steady retry-exhausted metric and the warn line, not as an Internal that is sticky on the client).
    fn map_status(s: reqwest::StatusCode) -> StoreError {
        if s.is_server_error() || s.as_u16() == 429 || s.as_u16() == 408 || s.as_u16() == 403 {
            StoreError::Transient(format!("status {s}"))
        } else {
            StoreError::Permanent(format!("status {s}"))
        }
    }
}
/// Runs `f` up to `attempts` times, pausing `delay` between tries, while it fails with a `Transient` store error (5xx, 408, 429, connection errors); a `Permanent` error or a success returns at once.
pub(crate) async fn retry_transient<T, F, Fut>(
    attempts: u32,
    delay: std::time::Duration,
    mut f: F,
) -> Result<T, StoreError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, StoreError>>,
{
    let mut n = 1;
    loop {
        match f().await {
            Err(StoreError::Transient(m)) if n < attempts => {
                tracing::debug!(attempt = n, error = %m, "chunk store: transient failure, retrying");
                n += 1;
                tokio::time::sleep(delay).await;
            }
            r => return r,
        }
    }
}

/// Runs `one` with a bounded retry on `Transient` failures (pauses `delays_ms[i]` between attempts, `delays_ms.len() + 1` attempts at most) and HEDGES every attempt: when it has not answered after `hedge_ms`, a second
/// identical call is raced against it and the first completion wins. For idempotent, side-effect free calls only (HEAD). `on_fail(start, error)` is called for every failed attempt that gets retried.
pub(crate) async fn retry_hedged<T, F, Fut>(
    one: F,
    delays_ms: &[u64],
    hedge_ms: u64,
    mut on_fail: impl FnMut(std::time::Instant, StoreError),
) -> Result<T, StoreError>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, StoreError>>,
{
    let mut attempt = 0usize;
    loop {
        let t_a = std::time::Instant::now();
        let first = one();
        tokio::pin!(first);
        let res = tokio::select! {
            r = &mut first => r,
            () = tokio::time::sleep(std::time::Duration::from_millis(hedge_ms)) => {
                let second = one();
                tokio::pin!(second);
                tokio::select! { r = &mut first => r, r = &mut second => r }
            }
        };
        match res {
            Err(StoreError::Transient(m)) if attempt < delays_ms.len() => {
                tracing::debug!(attempt = attempt + 1, error = %m, "chunk store: transient failure, retrying");
                on_fail(t_a, StoreError::Transient(m));
                tokio::time::sleep(std::time::Duration::from_millis(delays_ms[attempt])).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

#[async_trait::async_trait]
impl ChunkStore for S3Store {
    fn name(&self) -> &'static str {
        "s3"
    }
    fn scheme(&self) -> String {
        self.p.scheme().into()
    }
    async fn head(&self, key: &str) -> Result<Option<ObjMeta>, StoreError> {
        let t0 = std::time::Instant::now();
        let url = self.p.presign("HEAD", key, None, 60, now_ms()).url;
        // BOUNDED retry: up to 4 attempts with 100 / 300 / 700 ms backoff on a transient failure (5xx, 408, 429, connection errors), and every attempt is HEDGED: when the answer is not there after 600 ms
        // a second identical HEAD is raced against it (on the S3-compatible store measured, 1-2 percent of requests took over 1.3 s and 0.4 percent over 5 s; HEAD is idempotent and free of side effects). A Permanent error or a
        // success returns at once; each failed attempt is counted under op="head_attempt" so the 503 rate stays visible although the call recovers.
        let one = || async {
            let resp = self.http.head(&url).send().await.map_err(|e| Self::map_err(&e))?;
            let st = resp.status();
            if st.as_u16() == 404 {
                return Ok(None);
            }
            if !st.is_success() {
                // which gateway answered (no secret: the presigned URL is never logged)
                let h = |n: &str| {
                    resp.headers()
                        .get(n)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("-")
                        .chars()
                        .take(80)
                        .collect::<String>()
                };
                tracing::warn!(status = st.as_u16(), key = %key, server = %h("server"), request_id = %h("x-amz-request-id"), id2 = %h("x-amz-id-2"), via = %h("via"), date = %h("date"), "chunk store: HEAD refused");
                return Err(Self::map_status(st));
            }
            let len = resp
                .headers()
                .get("content-length")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| StoreError::Permanent("HEAD without Content-Length".into()))?;
            let lm = resp
                .headers()
                .get("last-modified")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| httpdate::parse_http_date(v).ok())
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
            Ok::<_, StoreError>(Some(ObjMeta {
                len,
                last_modified_ms: lm,
            }))
        };
        let r: Result<Option<ObjMeta>, StoreError> = retry_hedged(one, &[100, 300, 700], 600, |t_a, e| {
            observe("head_attempt", t_a, &Err::<Option<ObjMeta>, StoreError>(e), false)
        })
        .await;
        observe("head", t0, &r, matches!(r, Ok(None)));
        r
    }
    async fn get_range(&self, key: &str, off: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        let t0 = std::time::Instant::now();
        let url = self.p.presign("GET", key, None, 60, now_ms()).url;
        let r: Result<Vec<u8>, StoreError> = async {
            let resp = self
                .http
                .get(&url)
                .header("Range", format!("bytes={off}-{}", off + len.max(1) - 1))
                .send()
                .await
                .map_err(|e| Self::map_err(&e))?;
            let st = resp.status();
            if !st.is_success() {
                if st.as_u16() == 404 {
                    return Err(StoreError::Permanent("object missing".into()));
                }
                return Err(Self::with_code(Self::map_status(st), resp.text().await.ok()));
            }
            Ok(resp.bytes().await.map_err(|e| Self::map_err(&e))?.to_vec())
        }
        .await;
        observe("get", t0, &r, false);
        r
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let t0 = std::time::Instant::now();
        let url = self.p.presign("DELETE", key, None, 60, now_ms()).url;
        let r: Result<(), StoreError> = async {
            let resp = self.http.delete(&url).send().await.map_err(|e| Self::map_err(&e))?;
            let st = resp.status();
            if st.is_success() || st.as_u16() == 404 {
                Ok(())
            } else {
                Err(Self::with_code(Self::map_status(st), resp.text().await.ok()))
            }
        }
        .await;
        observe("delete", t0, &r, false);
        r
    }
    async fn list(&self, volume: &str) -> Result<Vec<(String, ObjMeta)>, StoreError> {
        let t0 = std::time::Instant::now();
        let r: Result<Vec<(String, ObjMeta)>, StoreError> = async {
            let (mut out, mut token) = (Vec::new(), None::<String>);
            loop {
                let url = self
                    .p
                    .presign_list(&format!("{volume}/"), token.as_deref(), 120, now_ms());
                let resp = self.http.get(&url).send().await.map_err(|e| Self::map_err(&e))?;
                let st = resp.status();
                let body = resp.text().await.map_err(|e| Self::map_err(&e))?;
                if !st.is_success() {
                    return Err(Self::with_code(Self::map_status(st), Some(body)));
                }
                let (items, next) = parse_list_page(&body);
                for (k, size, lm) in items {
                    out.push((
                        k.strip_prefix(&self.p.prefix).unwrap_or(&k).to_string(),
                        ObjMeta {
                            len: size,
                            last_modified_ms: lm,
                        },
                    ));
                }
                match next {
                    Some(t) => token = Some(t),
                    None => return Ok(out),
                }
            }
        }
        .await;
        observe("list", t0, &r, false);
        r
    }
    async fn spill(&self, volume: &str, data: &[u8]) -> Result<bloom_fs_core::model::ObjRef, StoreError> {
        let (key, r) =
            make_ref(volume, data).ok_or_else(|| StoreError::Permanent("bad volume id or chunk size".into()))?;
        let t0 = std::time::Instant::now();
        let pre = self.p.presign("PUT", &key, Some(data.len() as u64), 60, now_ms());
        let res: Result<(), StoreError> = async {
            let mut rq = self.http.put(&pre.url).body(data.to_vec());
            for (k, v) in &pre.headers {
                if !k.eq_ignore_ascii_case("content-length") {
                    rq = rq.header(k.as_str(), v.as_str());
                }
            }
            let resp = rq.send().await.map_err(|e| Self::map_err(&e))?;
            let st = resp.status();
            if st.is_success() {
                Ok(())
            } else {
                Err(Self::with_code(Self::map_status(st), resp.text().await.ok()))
            }
        }
        .await;
        observe("put", t0, &res, false);
        if res.is_ok() {
            CS.put_bytes.inc_by(data.len() as u64);
        }
        res.map(|()| r)
    }
    fn presign(&self, method: &str, key: &str, len: Option<u64>, ttl_s: u32, now_ms: i64) -> Presigned {
        self.public
            .as_ref()
            .unwrap_or(&self.p)
            .presign(method, key, len, ttl_s, now_ms)
    }
}

/// `BLOOMD_CHUNK_SELFTEST=1`: at startup PUT (presigned, from this process), HEAD, ranged GET and DELETE of a throwaway 1 KiB object `selftest/<random hex>` and log each outcome
/// (status codes and S3 error codes only: never a URL, never a credential). Tells an operator which of the four operations a store or a signature scheme refuses.
pub async fn selftest(store: Arc<dyn ChunkStore>) {
    let mut raw = [0u8; 32];
    if ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw).is_err() {
        return;
    }
    let key = format!("selftest/{}", hex(&raw));
    let body = vec![0x5au8; 1024];
    let pre = store.presign("PUT", &key, Some(1024), 60, now_ms());
    let http = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(20))
        .build()
    {
        Ok(c) => c,
        Err(_) => return,
    };
    let mut rq = http.put(&pre.url).body(body.clone());
    for (k, v) in &pre.headers {
        rq = rq.header(k.as_str(), v.as_str());
    }
    let put = match rq.send().await {
        Ok(r) => {
            let st = r.status();
            let code = if st.is_success() {
                None
            } else {
                r.text().await.ok().and_then(|b| {
                    let a = b.find("<Code>")? + 6;
                    let z = b[a..].find("</Code>")?;
                    Some(b[a..a + z].chars().take(64).collect::<String>())
                })
            };
            format!("{}{}", st.as_u16(), code.map(|c| format!(" {c}")).unwrap_or_default())
        }
        Err(e) => format!("error {}", e.without_url()),
    };
    let head = match store.head(&key).await {
        Ok(Some(m)) => format!("ok len={} lm_ms={}", m.len, m.last_modified_ms),
        Ok(None) => "missing".into(),
        Err(e) => format!("{e}"),
    };
    let get = match store.get_range(&key, 0, 16).await {
        Ok(b) => format!("ok {} bytes", b.len()),
        Err(e) => format!("{e}"),
    };
    let del = match store.delete(&key).await {
        Ok(()) => "ok".into(),
        Err(e) => format!("{e}"),
    };
    tracing::info!(store = store.name(), scheme = %store.scheme(), put = %put, head = %head, get = %get, delete = %del, "chunk store selftest");
}

// ------------------------------------------------------------------------------------------------ mem / dir stand-ins
enum Backing {
    Mem(Mutex<HashMap<String, (Arc<Vec<u8>>, i64)>>),
    Dir(PathBuf),
}
/// `mem` / `dir`: an object store in this process (or a directory) plus [`serve_standin`], which serves the presigned URLs over plain HTTP.
pub struct LocalStore {
    b: Backing,
    p: Presigner,
}
impl LocalStore {
    pub fn new(dir: Option<PathBuf>, p: Presigner) -> Self {
        Self {
            b: match dir {
                Some(d) => Backing::Dir(d),
                None => Backing::Mem(Mutex::default()),
            },
            p,
        }
    }
    fn path(d: &std::path::Path, key: &str) -> PathBuf {
        d.join(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> std::io::Result<()> {
        match &self.b {
            Backing::Mem(m) => {
                m.lock_unpoisoned().insert(key.to_string(), (Arc::new(data), now_ms()));
                Ok(())
            }
            Backing::Dir(d) => {
                let f = Self::path(d, key);
                if let Some(par) = f.parent() {
                    std::fs::create_dir_all(par)?;
                }
                let tmp = f.with_extension("tmp");
                std::fs::write(&tmp, &data)?;
                std::fs::rename(tmp, f)
            }
        }
    }
    fn get(&self, key: &str) -> Option<(Arc<Vec<u8>>, i64)> {
        match &self.b {
            Backing::Mem(m) => m.lock_unpoisoned().get(key).cloned(),
            Backing::Dir(d) => {
                let f = Self::path(d, key);
                let data = std::fs::read(&f).ok()?;
                let lm = std::fs::metadata(&f)
                    .ok()?
                    .modified()
                    .ok()?
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()?;
                Some((Arc::new(data), i64::try_from(lm.as_millis()).unwrap_or(0)))
            }
        }
    }
    fn remove(&self, key: &str) {
        match &self.b {
            Backing::Mem(m) => {
                m.lock_unpoisoned().remove(key);
            }
            Backing::Dir(d) => {
                let _ = std::fs::remove_file(Self::path(d, key));
            }
        }
    }
}
#[async_trait::async_trait]
impl ChunkStore for LocalStore {
    fn name(&self) -> &'static str {
        match self.b {
            Backing::Mem(_) => "mem",
            Backing::Dir(_) => "dir",
        }
    }
    fn scheme(&self) -> String {
        self.p.scheme().into()
    }
    async fn head(&self, key: &str) -> Result<Option<ObjMeta>, StoreError> {
        let t0 = std::time::Instant::now();
        let r = Ok(self.get(key).map(|(d, lm)| ObjMeta {
            len: d.len() as u64,
            last_modified_ms: lm,
        }));
        observe("head", t0, &r, matches!(r, Ok(None)));
        r
    }
    async fn get_range(&self, key: &str, off: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        let t0 = std::time::Instant::now();
        let r = match self.get(key) {
            Some((d, _)) => {
                let a = usize::try_from(off).unwrap_or(usize::MAX).min(d.len());
                let b = a
                    .saturating_add(usize::try_from(len).unwrap_or(usize::MAX))
                    .min(d.len());
                Ok(d[a..b].to_vec())
            }
            None => Err(StoreError::Permanent("object missing".into())),
        };
        observe("get", t0, &r, false);
        r
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let t0 = std::time::Instant::now();
        self.remove(key);
        let r = Ok(());
        observe("delete", t0, &r, false);
        r
    }
    async fn list(&self, volume: &str) -> Result<Vec<(String, ObjMeta)>, StoreError> {
        let pre = format!("{volume}/");
        Ok(match &self.b {
            Backing::Mem(m) => m
                .lock_unpoisoned()
                .iter()
                .filter(|(k, _)| k.starts_with(&pre))
                .map(|(k, (d, lm))| {
                    (
                        k.clone(),
                        ObjMeta {
                            len: d.len() as u64,
                            last_modified_ms: *lm,
                        },
                    )
                })
                .collect(),
            Backing::Dir(d) => std::fs::read_dir(d.join(volume))
                .map(|rd| {
                    rd.filter_map(Result::ok)
                        .filter_map(|e| {
                            let md = e.metadata().ok()?;
                            let lm = md.modified().ok()?.duration_since(std::time::UNIX_EPOCH).ok()?;
                            Some((
                                format!("{pre}{}", e.file_name().to_string_lossy()),
                                ObjMeta {
                                    len: md.len(),
                                    last_modified_ms: i64::try_from(lm.as_millis()).unwrap_or(0),
                                },
                            ))
                        })
                        .collect()
                })
                .unwrap_or_default(),
        })
    }
    async fn spill(&self, volume: &str, data: &[u8]) -> Result<bloom_fs_core::model::ObjRef, StoreError> {
        let (key, r) =
            make_ref(volume, data).ok_or_else(|| StoreError::Permanent("bad volume id or chunk size".into()))?;
        let t0 = std::time::Instant::now();
        let res = self
            .put(&key, data.to_vec())
            .map_err(|e| StoreError::Permanent(format!("local store: {e}")));
        observe("put", t0, &res, false);
        if res.is_ok() {
            CS.put_bytes.inc_by(data.len() as u64);
        }
        res.map(|()| r)
    }
    fn presign(&self, method: &str, key: &str, len: Option<u64>, ttl_s: u32, now_ms: i64) -> Presigned {
        self.p.presign(method, key, len, ttl_s, now_ms)
    }
}

fn http_date(ms: i64) -> String {
    httpdate::fmt_http_date(std::time::UNIX_EPOCH + std::time::Duration::from_millis(u64::try_from(ms).unwrap_or(0)))
}

/// The stand-in HTTP listener: PUT / GET (Range) / HEAD / DELETE on the presigned URLs of a [`LocalStore`], one request per connection. Bodies are capped at 16 MiB.
pub async fn serve_standin(addr: std::net::SocketAddr, store: Arc<LocalStore>) -> std::io::Result<()> {
    let l = tokio::net::TcpListener::bind(addr).await?;
    loop {
        let (sock, _) = l.accept().await?;
        let st = store.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(60), standin_conn(sock, st)).await;
        });
    }
}
async fn standin_conn(mut s: tokio::net::TcpStream, st: Arc<LocalStore>) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(4096);
    let head_end = loop {
        let mut chunk = [0u8; 4096];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        if buf.len() > 16 << 10 {
            return reply(&mut s, 400, "header too large", &[], b"").await;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let start = lines.next().unwrap_or_default();
    let mut it = start.split(' ');
    let (method, target) = (
        it.next().unwrap_or_default().to_string(),
        it.next().unwrap_or_default().to_string(),
    );
    let hdr: HashMap<String, String> = lines
        .filter_map(|l| {
            l.split_once(':')
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        })
        .collect();
    let (path, query) = target.split_once('?').map_or((target.as_str(), ""), |(a, b)| (a, b));
    // read the declared body BEFORE answering anything (a reply sent while the peer is still writing resets the connection, which kills `kubectl port-forward`)
    let len: usize = hdr.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    if len > 16 << 20 {
        return reply(&mut s, 400, "body too large", &[], b"").await;
    }
    if len > 0
        && hdr
            .get("expect")
            .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
    }
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < len {
        let mut chunk = vec![0u8; (len - body.len()).min(1 << 20)];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(len);
    if !st.p.verify(&method, path, query, &hdr, now_ms()) {
        return reply(&mut s, 403, "SignatureDoesNotMatch", &[], b"").await;
    }
    let Some(key) = st.p.key_of_path(path) else {
        return reply(&mut s, 400, "bad key", &[], b"").await;
    };
    // BLOOMD_CHUNK_STANDIN_DELAY_MS: a latency knob for benchmarks on a local-disk store: every PUT / GET / HEAD takes this many milliseconds longer (concurrent requests overlap: latency, not bandwidth),
    // to stand for the 20-30 ms an object store answers with
    static DELAY: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let delay = *DELAY.get_or_init(|| {
        std::env::var("BLOOMD_CHUNK_STANDIN_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    });
    if delay > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
    match method.as_str() {
        "PUT" => {
            let etag = hex(ring::digest::digest(&ring::digest::SHA256, &body).as_ref());
            let r = tokio::task::spawn_blocking({
                let st = st.clone();
                let key = key.clone();
                move || st.put(&key, body)
            })
            .await;
            if matches!(r, Ok(Ok(()))) {
                reply(&mut s, 200, "OK", &[("ETag", format!("\"{etag}\""))], b"").await
            } else {
                reply(&mut s, 500, "put failed", &[], b"").await
            }
        }
        "GET" | "HEAD" => {
            let Some((data, lm)) = st.get(&key) else {
                return reply(&mut s, 404, "NoSuchKey", &[], b"").await;
            };
            let total = data.len();
            let (mut a, mut b, mut code) = (0usize, total, 200);
            if let Some(r) = hdr.get("range").and_then(|r| r.strip_prefix("bytes=")) {
                if let Some((x, y)) = r.split_once('-') {
                    a = x.parse().unwrap_or(0).min(total);
                    b = y.parse::<usize>().map_or(total, |v| (v + 1).min(total));
                    code = 206;
                }
            }
            let mut h = vec![("Last-Modified", http_date(lm))];
            if code == 206 {
                h.push(("Content-Range", format!("bytes {a}-{}/{total}", b.saturating_sub(1))));
            }
            let body: &[u8] = if method == "GET" { &data[a..b.max(a)] } else { b"" };
            let clen = if method == "HEAD" { total } else { body.len() };
            h.push(("Content-Length-Override", clen.to_string()));
            reply(
                &mut s,
                code,
                if code == 206 { "Partial Content" } else { "OK" },
                &h,
                body,
            )
            .await
        }
        "DELETE" => {
            st.remove(&key);
            reply(&mut s, 204, "No Content", &[], b"").await
        }
        _ => reply(&mut s, 405, "method not allowed", &[], b"").await,
    }
}
async fn reply(
    s: &mut tokio::net::TcpStream,
    code: u16,
    text: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> std::io::Result<()> {
    let mut o = format!("HTTP/1.1 {code} {text}\r\nconnection: close\r\n");
    let mut clen = body.len().to_string();
    for (k, v) in headers {
        if *k == "Content-Length-Override" {
            clen = v.clone();
        } else {
            o.push_str(&format!("{k}: {v}\r\n"));
        }
    }
    o.push_str(&format!("Content-Length: {clen}\r\n\r\n"));
    s.write_all(o.as_bytes()).await?;
    s.write_all(body).await?;
    s.shutdown().await
}

// ------------------------------------------------------------------------------------------------ configuration
/// Policy answered by ChunkStoreInfo.
#[derive(Clone, Debug)]
pub struct Policy {
    pub url_ttl_s: u32,
    pub outstanding_cap: u64,
}
/// Everything `BLOOMD_CHUNK_STORE` decides. `None` = off (or misconfigured: a WARN names the missing variable, never a value).
pub struct Configured {
    pub store: Arc<dyn ChunkStore>,
    pub policy: Policy,
    pub standin: Option<(Arc<LocalStore>, std::net::SocketAddr)>,
}

/// An environment value, trimmed and with ONE pair of surrounding quotes removed (a Secret built from a shell-style env file keeps them).
fn env(k: &str) -> Option<String> {
    let v = std::env::var(k).ok()?;
    let v = v.trim();
    let v = if v.len() >= 2 && ((v.starts_with('"') && v.ends_with('"')) || (v.starts_with('\'') && v.ends_with('\'')))
    {
        &v[1..v.len() - 1]
    } else {
        v
    };
    Some(v.trim().to_string()).filter(|v| !v.is_empty())
}
/// First of `names` that holds a usable value: not empty and not an unexpanded shell reference (`$VAR`).
fn env_first(names: &[&str]) -> Option<String> {
    names.iter().find_map(|n| env(n).filter(|v| !v.contains('$')))
}
const KEY_ID_VARS: [&str; 2] = ["BLOOMD_CHUNK_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"];
const SECRET_VARS: [&str; 2] = ["BLOOMD_CHUNK_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"];

/// Reads the configuration:
///  `BLOOMD_CHUNK_STORE=off|mem|dir|s3` (default off)
///  s3:  `BLOOMD_CHUNK_ENDPOINT`, `BLOOMD_CHUNK_BUCKET`, `BLOOMD_CHUNK_REGION` (default us-east-1), credentials = the first usable of `BLOOMD_CHUNK_ACCESS_KEY_ID` | `AWS_ACCESS_KEY_ID` (and the matching *_SECRET*), `BLOOMD_CHUNK_PREFIX` (default `chunks/`),
///       `BLOOMD_CHUNK_SIGV=2|4` (default 2), `BLOOMD_CHUNK_PATH_STYLE=1|0` (default 1), `BLOOMD_CHUNK_SIGN_LENGTH=0|1` (V4 only, default 0)
///  mem/dir: `BLOOMD_CHUNK_DIR` (dir), `BLOOMD_CHUNK_STANDIN_LISTEN` (default 0.0.0.0:9099), `BLOOMD_CHUNK_PUBLIC_URL` (the URL clients reach the listener at, required)
///  all: `BLOOMD_CHUNK_URL_TTL_S` (default 900, max 900), `BLOOMD_CHUNK_OUTSTANDING_MB` (per-volume cap of presigned-but-uncommitted bytes, default 1024)
#[must_use]
pub fn configure() -> Option<Configured> {
    let mode = env("BLOOMD_CHUNK_STORE").unwrap_or_else(|| "off".into());
    let ttl = env("BLOOMD_CHUNK_URL_TTL_S")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(900)
        .clamp(1, 900);
    let cap = env("BLOOMD_CHUNK_OUTSTANDING_MB")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1024)
        << 20;
    let policy = Policy {
        url_ttl_s: ttl,
        outstanding_cap: cap,
    };
    let ver = if env("BLOOMD_CHUNK_SIGV").as_deref() == Some("4") {
        SigV::V4
    } else {
        SigV::V2
    };
    let sign_length = env("BLOOMD_CHUNK_SIGN_LENGTH").as_deref() == Some("1");
    match mode.as_str() {
        "off" => None,
        "s3" => {
            let mut missing: Vec<&str> = ["BLOOMD_CHUNK_ENDPOINT", "BLOOMD_CHUNK_BUCKET"]
                .into_iter()
                .filter(|k| env(k).is_none())
                .collect();
            if env_first(&KEY_ID_VARS).is_none() {
                missing.push("access key id (BLOOMD_CHUNK_ACCESS_KEY_ID | AWS_ACCESS_KEY_ID)");
            }
            if env_first(&SECRET_VARS).is_none() {
                missing.push("secret key (BLOOMD_CHUNK_SECRET_ACCESS_KEY | AWS_SECRET_ACCESS_KEY)");
            }
            if !missing.is_empty() {
                tracing::warn!(missing = ?missing, "BLOOMD_CHUNK_STORE=s3 but variables are missing: chunk store DISABLED");
                return None;
            }
            let prefix = env("BLOOMD_CHUNK_PREFIX").unwrap_or_else(|| "chunks/".into());
            let p = match Presigner::new(
                &env("BLOOMD_CHUNK_ENDPOINT")?,
                &env("BLOOMD_CHUNK_BUCKET")?,
                &env("BLOOMD_CHUNK_REGION").unwrap_or_else(|| "us-east-1".into()),
                &prefix,
                env("BLOOMD_CHUNK_PATH_STYLE").as_deref() != Some("0"),
                ver,
                sign_length,
                env_first(&KEY_ID_VARS)?,
                Secret(env_first(&SECRET_VARS)?),
            ) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(error = %e, "chunk store configuration refused: DISABLED");
                    return None;
                }
            };
            tracing::info!(bucket = %p.bucket, prefix = %p.prefix, scheme = p.scheme(), path_style = p.path_style, "chunk store: s3");
            // BLOOMD_CHUNK_PUBLIC_ENDPOINT: the endpoint clients reach the store at when it differs from the server's own (a port-forward, a stand-in behind a pod IP): URLs for clients are signed for it
            let public = env("BLOOMD_CHUNK_PUBLIC_ENDPOINT").and_then(|pe| {
                Presigner::new(
                    &pe,
                    &p.bucket,
                    &p.region,
                    &p.prefix,
                    p.path_style,
                    p.ver,
                    p.sign_length,
                    env_first(&KEY_ID_VARS)?,
                    Secret(env_first(&SECRET_VARS)?),
                )
                .ok()
            });
            if public.is_some() {
                tracing::info!("chunk store: client URLs are signed for BLOOMD_CHUNK_PUBLIC_ENDPOINT");
            }
            match S3Store::new(p, public) {
                Ok(s) => Some(Configured {
                    store: Arc::new(s),
                    policy,
                    standin: None,
                }),
                Err(e) => {
                    tracing::warn!(error = %e, "chunk store: DISABLED");
                    None
                }
            }
        }
        "mem" | "dir" => {
            let Some(public) = env("BLOOMD_CHUNK_PUBLIC_URL") else {
                tracing::warn!("BLOOMD_CHUNK_STORE={mode} needs BLOOMD_CHUNK_PUBLIC_URL: chunk store DISABLED");
                return None;
            };
            let listen: std::net::SocketAddr = match env("BLOOMD_CHUNK_STANDIN_LISTEN")
                .unwrap_or_else(|| "0.0.0.0:9099".into())
                .parse()
            {
                Ok(a) => a,
                Err(_) => {
                    tracing::warn!("BLOOMD_CHUNK_STANDIN_LISTEN is not an address: chunk store DISABLED");
                    return None;
                }
            };
            let dir = if mode == "dir" {
                match env("BLOOMD_CHUNK_DIR") {
                    Some(d) => Some(PathBuf::from(d)),
                    None => {
                        tracing::warn!("BLOOMD_CHUNK_STORE=dir needs BLOOMD_CHUNK_DIR: chunk store DISABLED");
                        return None;
                    }
                }
            } else {
                None
            };
            // a process-lifetime random credential: the stand-in URLs are only valid for this process and carry no real secret
            let mut raw = [0u8; 24];
            if ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw).is_err() {
                return None;
            }
            let p = match Presigner::new(
                &public,
                "standin",
                "us-east-1",
                "chunks/",
                true,
                ver,
                sign_length,
                "STANDIN".into(),
                Secret(hex(&raw)),
            ) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(error = %e, "chunk store configuration refused: DISABLED");
                    return None;
                }
            };
            tracing::info!(mode = %mode, scheme = p.scheme(), "chunk store: stand-in (listener {listen})");
            let st = Arc::new(LocalStore::new(dir, p));
            Some(Configured {
                store: st.clone(),
                policy,
                standin: Some((st, listen)),
            })
        }
        other => {
            tracing::warn!(mode = %other, "unknown BLOOMD_CHUNK_STORE: chunk store DISABLED");
            None
        }
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    #[tokio::test]
    async fn retries_a_transient_failure_once_and_never_a_permanent_one() {
        let calls = AtomicU32::new(0);
        let r = retry_transient(2, std::time::Duration::from_millis(1), || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err(StoreError::Transient("status 503 Service Unavailable".into()))
                } else {
                    Ok(7u32)
                }
            }
        })
        .await;
        assert_eq!(
            (r, calls.load(Ordering::SeqCst)),
            (Ok(7), 2),
            "503 then OK: answered OK after exactly one retry"
        );
        let calls = AtomicU32::new(0);
        let r: Result<u32, _> = retry_transient(2, std::time::Duration::from_millis(1), || {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Err(StoreError::Permanent("403".into())) }
        })
        .await;
        assert_eq!(
            (r.is_err(), calls.load(Ordering::SeqCst)),
            (true, 1),
            "a permanent error is not retried"
        );
        let calls = AtomicU32::new(0);
        let r: Result<u32, _> = retry_transient(2, std::time::Duration::from_millis(1), || {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Err(StoreError::Transient("503".into())) }
        })
        .await;
        assert_eq!(
            (r.is_err(), calls.load(Ordering::SeqCst)),
            (true, 2),
            "a persistent 503 is tried exactly twice, then surfaced"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn aws_v4() -> Presigner {
        Presigner::new(
            "https://s3.amazonaws.com",
            "examplebucket",
            "us-east-1",
            "",
            false,
            SigV::V4,
            false,
            "AKIAIOSFODNN7EXAMPLE".into(),
            Secret("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        )
        .unwrap()
    }
    #[test]
    fn civil_roundtrip() {
        assert_eq!(civil(1_369_353_600), (2013, 5, 24, 0, 0, 0));
        assert_eq!(parse_amz_date("20130524T000000Z"), Some(1_369_353_600));
        assert_eq!(
            parse_amz_date(&format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", 2026, 11, 12, 13, 5, 9)).map(civil),
            Some((2026, 11, 12, 13, 5, 9))
        );
    }
    /// Client URLs (trait `presign`) are signed for BLOOMD_CHUNK_PUBLIC_ENDPOINT when set; the server's own presigner stays on the internal endpoint.
    #[test]
    fn s3store_client_urls_use_the_public_endpoint() {
        let mk = |ep: &str| {
            Presigner::new(
                ep,
                "b",
                "us-east-1",
                "pre/",
                true,
                SigV::V4,
                false,
                "K".into(),
                Secret("S".into()),
            )
            .unwrap()
        };
        let st = S3Store::new(mk("http://172.16.0.130:19002"), Some(mk("http://127.0.0.1:19002"))).unwrap();
        let u = ChunkStore::presign(&st, "PUT", "vol/ab", Some(1), 60, 1_700_000_000_000).url;
        assert!(u.starts_with("http://127.0.0.1:19002/"), "{u}");
        let st2 = S3Store::new(mk("http://172.16.0.130:19002"), None).unwrap();
        assert!(
            ChunkStore::presign(&st2, "GET", "vol/ab", None, 60, 1_700_000_000_000)
                .url
                .starts_with("http://172.16.0.130:19002/")
        );
    }
    /// AWS documentation example "Authenticating Requests: Using Query Parameters (AWS Signature Version 4)": GET /test.txt, expires 86400, 2013-05-24T00:00:00Z.
    #[test]
    fn sigv4_aws_documented_vector() {
        // virtual-host style (host examplebucket.s3.amazonaws.com), the key is `test.txt` (not our `<volume>/<hex>` form: presign() does not care)
        let p = aws_v4().presign("GET", "test.txt", None, 86_400, 1_369_353_600_000);
        assert!(
            p.url
                .ends_with("X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"),
            "{}",
            p.url
        );
        assert!(p.url.starts_with("https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host"));
    }
    /// AWS documentation example "Query String Request Authentication Alternative" (SigV2): GET /photos/puppy.jpg, Expires 1175139620.
    #[test]
    fn sigv2_aws_documented_vector() {
        let p = Presigner::new(
            "https://s3.amazonaws.com",
            "johnsmith",
            "us-east-1",
            "",
            false,
            SigV::V2,
            false,
            "AKIAIOSFODNN7EXAMPLE".into(),
            Secret("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        )
        .unwrap();
        let u = p.presign("GET", "photos/puppy.jpg", None, 60, 1_175_139_560_000);
        assert_eq!(
            u.url,
            "https://johnsmith.s3.amazonaws.com/photos/puppy.jpg?AWSAccessKeyId=AKIAIOSFODNN7EXAMPLE&Expires=1175139620&Signature=NpgCjnDzrM%2BWFzoENXmpNDUsSn8%3D"
        );
        assert!(u.headers.is_empty());
    }
    fn standin(ver: SigV, sign_length: bool) -> Presigner {
        Presigner::new(
            "http://127.0.0.1:9099",
            "standin",
            "us-east-1",
            "chunks/",
            true,
            ver,
            sign_length,
            "STANDIN".into(),
            Secret("s3cr3t-for-tests".into()),
        )
        .unwrap()
    }
    fn split(url: &str) -> (String, String, String) {
        let rest = url.strip_prefix("http://").unwrap();
        let (host, pq) = rest.split_once('/').unwrap();
        let (p, q) = pq.split_once('?').unwrap();
        (host.into(), format!("/{p}"), q.into())
    }
    #[test]
    fn verifier_accepts_own_signatures_and_rejects_tampering() {
        let key = format!("vol-1/{}", "ab".repeat(32));
        let now = 1_800_000_000_000i64;
        for (ver, sl) in [(SigV::V2, false), (SigV::V4, false), (SigV::V4, true)] {
            let p = standin(ver, sl);
            for method in ["PUT", "GET", "HEAD", "DELETE"] {
                let pre = p.presign(method, &key, Some(960_000), 900, now);
                let (host, path, q) = split(&pre.url);
                let mut h: HashMap<String, String> = pre
                    .headers
                    .iter()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                    .collect();
                h.insert("host".into(), host.clone());
                assert!(p.verify(method, &path, &q, &h, now + 1000), "{ver:?} {sl} {method}");
                assert!(
                    !p.verify(method, &path, &q, &h, now + 901_000),
                    "expired {ver:?} {method}"
                );
                let other = if method == "GET" { "PUT" } else { "GET" };
                assert!(
                    !p.verify(other, &path, &q, &h, now + 1000),
                    "method bound {ver:?} {method}"
                );
                let other_key = path.replace("ab", "ac");
                assert!(
                    !p.verify(method, &other_key, &q, &h, now + 1000),
                    "key bound {ver:?} {method}"
                );
                if sl && method == "PUT" {
                    let mut h2 = h.clone();
                    h2.insert("content-length".into(), "1".into());
                    assert!(!p.verify(method, &path, &q, &h2, now + 1000), "length bound");
                }
            }
        }
    }
    #[test]
    fn key_of_path_is_strict() {
        let p = standin(SigV::V2, false);
        let good = format!("/standin/chunks/vol-1/{}", "0f".repeat(32));
        assert_eq!(p.key_of_path(&good).unwrap(), format!("vol-1/{}", "0f".repeat(32)));
        for bad in [
            "/standin/chunks/../etc/passwd",
            "/other/chunks/vol-1/00",
            &format!("/standin/chunks/vol-1/{}", "0F".repeat(32)),
            &format!("/standin/chunks/a/b/{}", "0f".repeat(32)),
            "/standin/chunks/vol-1/zz",
        ] {
            assert!(p.key_of_path(bad).is_none(), "{bad}");
        }
    }
    #[test]
    fn list_page_parsing_and_signing() {
        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok/1+2=</NextContinuationToken><Contents><Key>chunks/vol-1/aa</Key><LastModified>2026-11-12T16:35:00.123Z</LastModified><Size>960000</Size></Contents><Contents><Key>chunks/vol-1/bb</Key><LastModified>2026-11-12T17:00:01.000Z</LastModified><Size>30000</Size></Contents></ListBucketResult>";
        let (items, tok) = parse_list_page(xml);
        assert_eq!(
            items,
            vec![
                ("chunks/vol-1/aa".to_string(), 960_000, 1_794_501_300_123),
                ("chunks/vol-1/bb".to_string(), 30_000, 1_794_502_801_000)
            ]
        );
        assert_eq!(tok.as_deref(), Some("tok/1+2="));
        assert_eq!(
            parse_list_page("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"),
            (vec![], None)
        );
        for ver in [SigV::V2, SigV::V4] {
            let p = Presigner::new(
                "https://s3.example",
                "bkt",
                "us-east-1",
                "chunks/",
                true,
                ver,
                false,
                "KEYID".into(),
                Secret("sec".into()),
            )
            .unwrap();
            let u = p.presign_list("vol-1/", Some("a b"), 120, 1_800_000_000_000);
            assert!(u.starts_with("https://s3.example/bkt/?"), "{u}");
            for part in [
                "continuation-token=a%20b",
                "list-type=2",
                "max-keys=1000",
                "prefix=chunks%2Fvol-1%2F",
            ] {
                assert!(u.contains(part), "{part} in {u}");
            } // V4 puts the X-Amz-* parameters first (sorted), V2 the list parameters
            assert!(u.contains(if ver == SigV::V2 {
                "Signature="
            } else {
                "X-Amz-Signature="
            }));
        }
    }
    #[test]
    fn secret_is_never_printed() {
        let s = Secret("topsecret".into());
        assert!(!format!("{s:?}").contains("topsecret"));
    }
}

#[cfg(test)]
mod retry_hedged_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    #[tokio::test]
    async fn recovers_after_two_transient_failures() {
        let n = AtomicUsize::new(0);
        let failed = AtomicUsize::new(0);
        let r = retry_hedged(
            || async {
                if n.fetch_add(1, SeqCst) < 2 {
                    Err(StoreError::Transient("503".into()))
                } else {
                    Ok(7u32)
                }
            },
            &[1, 1, 1],
            5_000,
            |_, _| {
                failed.fetch_add(1, SeqCst);
            },
        )
        .await;
        assert_eq!(r.unwrap(), 7);
        assert_eq!(n.load(SeqCst), 3);
        assert_eq!(failed.load(SeqCst), 2);
    }
    #[test]
    fn forbidden_is_transient_but_bad_request_is_not() {
        assert!(matches!(
            S3Store::map_status(reqwest::StatusCode::FORBIDDEN),
            StoreError::Transient(_)
        ));
        assert!(matches!(
            S3Store::map_status(reqwest::StatusCode::SERVICE_UNAVAILABLE),
            StoreError::Transient(_)
        ));
        assert!(matches!(
            S3Store::map_status(reqwest::StatusCode::BAD_REQUEST),
            StoreError::Permanent(_)
        ));
    }
    #[tokio::test]
    async fn gives_up_after_the_bound_with_the_transient_error() {
        let n = AtomicUsize::new(0);
        let r: Result<u32, StoreError> = retry_hedged(
            || async {
                n.fetch_add(1, SeqCst);
                Err(StoreError::Transient("503".into()))
            },
            &[1, 1, 1],
            5_000,
            |_, _| {},
        )
        .await;
        assert!(matches!(r, Err(StoreError::Transient(_))));
        assert_eq!(n.load(SeqCst), 4);
    }
    #[tokio::test]
    async fn a_permanent_error_returns_at_once() {
        let n = AtomicUsize::new(0);
        let r: Result<u32, StoreError> = retry_hedged(
            || async {
                n.fetch_add(1, SeqCst);
                Err(StoreError::Permanent("400".into()))
            },
            &[1, 1, 1],
            5_000,
            |_, _| {},
        )
        .await;
        assert!(matches!(r, Err(StoreError::Permanent(_))));
        assert_eq!(n.load(SeqCst), 1);
    }
    #[tokio::test]
    async fn a_hanging_first_call_is_beaten_by_the_hedge() {
        let n = AtomicUsize::new(0);
        let t0 = std::time::Instant::now();
        let r = retry_hedged(
            || async {
                if n.fetch_add(1, SeqCst) == 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    Ok(1u32)
                } else {
                    Ok(2u32)
                }
            },
            &[1],
            50,
            |_, _| {},
        )
        .await;
        assert_eq!(r.unwrap(), 2);
        assert!(t0.elapsed() < std::time::Duration::from_secs(2));
    }
}
