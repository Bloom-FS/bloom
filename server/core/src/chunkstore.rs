//! Chunk store seam: where the CONTENT of big extents lives when it is not inline in PostgreSQL.
//! The core stays pure problem-space: this is a trait plus pure helpers, no HTTP and no credentials. The server injects an implementation
//! (S3 over presigned URLs, or the in-memory / directory stand-ins) with [`set_chunk_store`], like the block source of `fsops`.
use std::sync::{Arc, OnceLock};

/// Object metadata from a HEAD.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjMeta {
    pub len: u64,
    pub last_modified_ms: i64,
}

/// A presigned request: the client sends `method` to `url` with exactly `headers`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Presigned {
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub expires_unix_ms: i64,
}

/// A store failure. `Transient` (timeouts, 5xx, connection errors) is retryable by the caller, `Permanent` (403, 400, a missing bucket) is not.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("chunk store transient failure: {0}")]
    Transient(String),
    #[error("chunk store failure: {0}")]
    Permanent(String),
}

#[async_trait::async_trait]
pub trait ChunkStore: Send + Sync {
    /// `"s3"`, `"mem"` or `"dir"` (metrics label).
    fn name(&self) -> &'static str;
    /// `"s3-presigned-v2"` or `"s3-presigned-v4"` (ChunkStoreInfo.scheme).
    fn scheme(&self) -> String;
    /// `None` = no such object.
    async fn head(&self, key: &str) -> Result<Option<ObjMeta>, StoreError>;
    /// Ranged GET (`len` bytes from `off`); the server's fallback read path.
    async fn get_range(&self, key: &str, off: u64, len: u64) -> Result<Vec<u8>, StoreError>;
    /// Every object of one volume (`<volume>/...`): (key without the store prefix, metadata). Read-only; the sweep's listing.
    async fn list(&self, volume: &str) -> Result<Vec<(String, ObjMeta)>, StoreError>;
    /// Idempotent: deleting a missing object is Ok.
    async fn delete(&self, key: &str) -> Result<(), StoreError>;
    /// TEST KNOB support (`BLOOMD_CHUNK_SPILL_ALL`): stores `data` (one chunk) as its own content addressed object `<volume>/<sha256>` and returns the pointer. Idempotent (same bytes, same key).
    async fn spill(&self, volume: &str, data: &[u8]) -> Result<crate::model::ObjRef, StoreError>;
    /// Presigns one request (a local computation, no network). `len`: the exact Content-Length of a PUT (signed when the scheme enforces it).
    fn presign(&self, method: &str, key: &str, len: Option<u64>, ttl_s: u32, now_ms: i64) -> Presigned;
}

static STORE: OnceLock<Arc<dyn ChunkStore>> = OnceLock::new();
/// Installs the process's chunk store (once, at startup). A second call is ignored.
pub fn set_chunk_store(s: Arc<dyn ChunkStore>) {
    let _ = STORE.set(s);
}
/// The installed store, `None` when `BLOOMD_CHUNK_STORE=off`.
#[must_use]
pub fn chunk_store() -> Option<Arc<dyn ChunkStore>> {
    STORE.get().cloned()
}

static SPILL_ALL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// TEST KNOB (`BLOOMD_CHUNK_SPILL_ALL=1`, never a deployment setting): every chunk the server writes on a generation-2 volume becomes a pointer chunk (one object per chunk), so the whole
/// oracle suite exercises the pointer paths (copy-up, truncate, merge, reaper, diff, quota) unchanged.
pub fn set_spill_all(on: bool) {
    SPILL_ALL.store(on, std::sync::atomic::Ordering::Relaxed);
}
#[must_use]
pub fn spill_all() -> bool {
    SPILL_ALL.load(std::sync::atomic::Ordering::Relaxed)
}

/// Extent bounds in whole chunks: 32..279 chunks (279 x 30,000 B is just under 8 MiB).
pub const EXTENT_MIN_CHUNKS: u32 = 32;
pub const EXTENT_MAX_CHUNKS: u32 = 279;
pub const EXTENT_PREF_CHUNKS: u32 = 140;
pub const MAX_EXTENTS_PER_CALL: usize = 8;
pub const SHA256_LEN: usize = 32;

/// Lower-case hex.
#[must_use]
pub fn hex(b: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push(D[usize::from(x >> 4)] as char);
        s.push(D[usize::from(x & 15)] as char);
    }
    s
}

/// The object key of an extent: `<volume>/<sha256 hex>`. `None` for a hash of the wrong length or a volume id that is not `[A-Za-z0-9-]{1,64}`
/// (the key is a path: no other component may ever be built from client input).
#[must_use]
pub fn object_key(volume: &str, sha256: &[u8]) -> Option<String> {
    if sha256.len() != SHA256_LEN
        || volume.is_empty()
        || volume.len() > 64
        || !volume.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        return None;
    }
    Some(format!("{volume}/{}", hex(sha256)))
}

/// Validates one extent length for `chunk_size`: a multiple of it, between the bounds.
#[must_use]
pub fn extent_len_ok(len: u64, chunk_size: u64) -> bool {
    chunk_size > 0
        && len % chunk_size == 0
        && (u64::from(EXTENT_MIN_CHUNKS)..=u64::from(EXTENT_MAX_CHUNKS)).contains(&(len / chunk_size))
}

/// One piece of a ReadPlan (the pure shape; the server turns `Remote` into presigned GETs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegKind {
    Inline(Vec<u8>),
    Remote {
        sha256: Vec<u8>,
        obj_len: u32,
        obj_off: u32,
        crcs: Vec<u32>,
    },
    Hole,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegSpec {
    pub offset: u64,
    pub len: u32,
    pub kind: SegKind,
}

/// The ReadPlan of chunks `first..=last` of a file of `size` bytes from the EFFECTIVE chunk rows (`rows`, top layer already won): whole chunks as stored, ascending and contiguous
/// (gaps and short rows become Hole segments), clipped at the end of file; adjacent chunks of one object that are adjacent IN the object merge into one Remote segment; inline bytes are
/// capped at `inline_cap` per plan (the plan then stops early). Returns (segments, next_offset, eof).
#[must_use]
pub fn plan_segments(
    rows: &std::collections::BTreeMap<i64, crate::model::Chunk>,
    first: i64,
    last: i64,
    ck: u64,
    size: u64,
    inline_cap: usize,
) -> (Vec<SegSpec>, u64, bool) {
    let mut out: Vec<SegSpec> = Vec::new();
    let mut inline_used = 0usize;
    let mut next = first as u64 * ck;
    let push_hole = |out: &mut Vec<SegSpec>, offset: u64, len: u32| {
        if len == 0 {
            return;
        }
        if let Some(SegSpec {
            offset: o,
            len: l,
            kind: SegKind::Hole,
        }) = out.last_mut()
        {
            if *o + u64::from(*l) == offset {
                *l += len;
                return;
            }
        }
        out.push(SegSpec {
            offset,
            len,
            kind: SegKind::Hole,
        });
    };
    for idx in first..=last {
        let cs = idx as u64 * ck;
        if cs >= size {
            break;
        }
        let want = ck.min(size - cs) as u32; // bytes of this chunk that belong to the file
        match rows.get(&idx) {
            Some(c) if c.r#ref.is_none() && !c.data.is_empty() => {
                let have = (c.data.len() as u32).min(want);
                if inline_used + have as usize > inline_cap && !out.is_empty() {
                    return (out, next, false);
                }
                inline_used += have as usize;
                out.push(SegSpec {
                    offset: cs,
                    len: have,
                    kind: SegKind::Inline(c.data[..have as usize].to_vec()),
                });
                push_hole(&mut out, cs + u64::from(have), want - have);
            }
            Some(crate::model::Chunk { r#ref: Some(r), .. }) => {
                let have = (r.len as u32).min(want);
                let (sha, off, crc) = (&r.sha256, r.off as u32, r.crc32c as u32);
                let merged = match out.last_mut() {
                    Some(SegSpec {
                        offset,
                        len,
                        kind:
                            SegKind::Remote {
                                sha256, obj_off, crcs, ..
                            },
                    }) if sha256 == sha
                        && *offset + u64::from(*len) == cs
                        && *obj_off + *len == off
                        && crcs.len() as u64 * ck == u64::from(*len) =>
                    {
                        *len += have;
                        crcs.push(crc);
                        true
                    }
                    _ => false,
                };
                if !merged {
                    out.push(SegSpec {
                        offset: cs,
                        len: have,
                        kind: SegKind::Remote {
                            sha256: sha.clone(),
                            obj_len: r.obj_len as u32,
                            obj_off: off,
                            crcs: vec![crc],
                        },
                    });
                }
                push_hole(&mut out, cs + u64::from(have), want - have);
            }
            _ => push_hole(&mut out, cs, want),
        }
        next = cs + u64::from(want);
    }
    let eof = next >= size;
    (out, next, eof)
}

/// Groups pointer chunks (in chunk order) into runs that are contiguous inside ONE object: each run becomes one ranged GET. `(object sha256, first offset, total length, member positions)`.
#[must_use]
pub fn group_runs(refs: &[(i64, crate::model::ObjRef)]) -> Vec<(Vec<u8>, i64, i64, Vec<usize>)> {
    let mut runs: Vec<(Vec<u8>, i64, i64, Vec<usize>)> = Vec::new();
    for (i, (_, r)) in refs.iter().enumerate() {
        if let Some((sha, off, len, members)) = runs.last_mut() {
            if *sha == r.sha256 && *off + *len == i64::from(r.off) {
                *len += i64::from(r.len);
                members.push(i);
                continue;
            }
        }
        runs.push((r.sha256.clone(), i64::from(r.off), i64::from(r.len), vec![i]));
    }
    runs
}

/// CRC-32C (Castagnoli, reflected, poly 0x82F63B78): the integrity check of a chunk read from an extent object.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    static TABLE: std::sync::LazyLock<[u32; 256]> = std::sync::LazyLock::new(|| {
        let mut t = [0u32; 256];
        for (i, e) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 == 1 { (c >> 1) ^ 0x82F6_3B78 } else { c >> 1 };
            }
            *e = c;
        }
        t
    });
    let mut c = !0u32;
    for &b in data {
        c = TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn keys_are_volume_slash_hex() {
        let sha = [0xabu8; 32];
        assert_eq!(object_key("vol-1", &sha).unwrap(), format!("vol-1/{}", "ab".repeat(32)));
        assert!(object_key("../x", &sha).is_none());
        assert!(object_key("a/b", &sha).is_none());
        assert!(object_key("", &sha).is_none());
        assert!(object_key("v", &sha[..31]).is_none());
        assert!(object_key(&"v".repeat(65), &sha).is_none());
    }
    #[test]
    fn crc32c_known_vectors() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
    }
    fn ptr(sha: u8, off: i32, len: i32) -> crate::model::Chunk {
        crate::model::Chunk::pointer(
            1,
            5,
            0,
            crate::model::ObjRef {
                sha256: vec![sha; 32],
                obj_len: 960_000,
                off,
                len,
                crc32c: 7,
            },
        )
    }
    fn rows(v: Vec<(i64, crate::model::Chunk)>) -> std::collections::BTreeMap<i64, crate::model::Chunk> {
        v.into_iter().collect()
    }
    #[test]
    fn plan_merges_adjacent_pointers_of_one_object_and_clips_at_eof() {
        let r = rows((0..4).map(|k| (k, ptr(1, k as i32 * 30_000, 30_000))).collect());
        let (segs, next, eof) = plan_segments(&r, 0, 3, 30_000, 100_000, 1 << 20);
        assert_eq!(segs.len(), 1, "one object, contiguous: one Remote");
        assert_eq!(
            segs[0].len,
            100_000.min(120_000 - 20_000),
            "chunk 3 is clipped by the file size (the segment ends at EOF)"
        );
        assert!(matches!(&segs[0].kind, SegKind::Remote { obj_off: 0, crcs, .. } if crcs.len() == 4));
        assert_eq!((next, eof), (100_000, true));
    }
    #[test]
    fn plan_splits_at_another_object_or_a_gap_and_fills_holes() {
        let r = rows(vec![
            (0, ptr(1, 0, 30_000)),
            (1, ptr(2, 0, 30_000)),
            (3, ptr(2, 30_000, 30_000)),
        ]);
        let (segs, _, eof) = plan_segments(&r, 0, 3, 30_000, 120_000, 1 << 20);
        let shape: Vec<(u64, u32, &str)> = segs
            .iter()
            .map(|s| {
                (
                    s.offset,
                    s.len,
                    match &s.kind {
                        SegKind::Remote { .. } => "R",
                        SegKind::Hole => "H",
                        SegKind::Inline(_) => "I",
                    },
                )
            })
            .collect();
        assert_eq!(
            shape,
            vec![
                (0, 30_000, "R"),
                (30_000, 30_000, "R"),
                (60_000, 30_000, "H"),
                (90_000, 30_000, "R")
            ]
        );
        assert!(eof);
    }
    #[test]
    fn plan_short_rows_become_holes_and_inline_is_capped() {
        let inl = |k: i64, n: usize| (k, crate::model::Chunk::inline(1, 5, k, vec![9; n]));
        let r = rows(vec![inl(0, 10_000), inl(1, 30_000), inl(2, 30_000)]);
        let (segs, next, eof) = plan_segments(&r, 0, 2, 30_000, 90_000, 35_000);
        assert_eq!(
            segs.iter().map(|s| (s.offset, s.len)).collect::<Vec<_>>(),
            vec![(0, 10_000), (10_000, 20_000)],
            "a short chunk is padded with a hole, the second chunk would exceed the inline cap"
        );
        assert_eq!((next, eof), (30_000, false), "the plan stops early at a chunk boundary");
    }
    #[test]
    fn runs_group_by_object_and_contiguous_offsets() {
        let r = |sha: u8, off: i32| crate::model::ObjRef {
            sha256: vec![sha; 32],
            obj_len: 0,
            off,
            len: 30_000,
            crc32c: 0,
        };
        let refs = vec![
            (0, r(1, 0)),
            (1, r(1, 30_000)),
            (2, r(1, 90_000)),
            (3, r(2, 0)),
            (4, r(2, 30_000)),
        ];
        let g = group_runs(&refs);
        assert_eq!(
            g.iter().map(|x| (x.1, x.2, x.3.clone())).collect::<Vec<_>>(),
            vec![
                (0, 60_000, vec![0, 1]),
                (90_000, 30_000, vec![2]),
                (0, 60_000, vec![3, 4])
            ]
        );
    }
    #[test]
    fn extent_bounds() {
        assert!(!extent_len_ok(31 * 30_000, 30_000));
        assert!(extent_len_ok(32 * 30_000, 30_000));
        assert!(extent_len_ok(279 * 30_000, 30_000));
        assert!(!extent_len_ok(280 * 30_000, 30_000));
        assert!(!extent_len_ok(32 * 30_000 + 1, 30_000));
        assert!(279 * 30_000 <= 8 << 20);
    }
}
