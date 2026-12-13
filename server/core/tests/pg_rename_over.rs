// Test code: clippy.toml's allow-unwrap-in-tests only covers #[test] fns and cfg(test) modules, not the helpers of an integration test crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]
//! Merge of RENAME-OVER files: a file saved by writing a new file and renaming it over the old one (`sed -i`, many editors, cargo) on one or both branches. With `lines` (`MergeReq.lines`) the three
//! contents are merged like an in-place "both modified" (merged, or refused with the line merge's reasons); without it nothing changes (`both changed` / `delete vs modify`), except that the
//! same bytes on both sides resolve. Hard links, symlinks and type changes keep their plain decision. Skipped unless `BLOOMD_TEST_PG_URL` is set.
//!   BLOOMD_TEST_PG_URL="host=127.0.0.1 port=45433 user=bloom dbname=postgres" cargo test -p bloom-fs-core --test pg_rename_over --release -- --nocapture
use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::fsops::{self, ROOT_INO, View};
use bloom_fs_core::merge::{self, Begin};
use bloom_fs_core::model::{CHUNKS_GENERATION, record_metadata};
use bloom_fs_core::pgglue::PgBlockSource;
use bloom_fs_store::{ModelGeneration, PgStore};

type Res<T> = Result<T, BloomFsError>;

/// BEGIN, body, COMMIT; a retryable failure redoes the whole body.
macro_rules! txn {
    ($s:expr, $body:block) => {{
        let mut tries = 0u32;
        loop {
            tries += 1;
            $s.begin().await.unwrap();
            let r: Res<_> = async $body.await;
            match r {
                Ok(v) => match $s.commit().await { Ok(()) => break Ok(v), Err(e) if e.is_retryable() && tries < 200 => continue, Err(e) => break Err(BloomFsError::from(e)) },
                Err(e) => { $s.rollback().await.ok(); if e.is_retryable() && tries < 200 { continue; } break Err(e); }
            }
        }
    }};
}

fn test_dsn() -> Option<String> {
    let v = std::env::var("BLOOMD_TEST_PG_URL").ok();
    if v.is_none() {
        eprintln!("SKIPPED: BLOOMD_TEST_PG_URL is not set (needs a PostgreSQL, see docs/TESTING.md)");
    }
    v
}

/// A fresh schema (dropped at the end of the test) and a volume name of its own (the commit / layer caches are per volume name).
struct T {
    s: PgStore,
    vol: String,
}
impl T {
    async fn new(dsn: &str, tag: &str) -> T {
        let schema = format!("rover_{tag}_{}", std::process::id());
        fsops::set_fixes(true, true);
        let ino_schema = format!("rover_inoblocks_{}", std::process::id());
        for _ in 0..20 {
            if PgStore::connect(
                dsn,
                &ino_schema,
                record_metadata().unwrap(),
                ModelGeneration(CHUNKS_GENERATION),
            )
            .await
            .is_ok()
            {
                break;
            }
        }
        fsops::set_block_source(std::sync::Arc::new(PgBlockSource {
            dsn: dsn.into(),
            schema: ino_schema,
            meta: record_metadata().unwrap(),
            generation: ModelGeneration(CHUNKS_GENERATION),
        }));
        let mut s = PgStore::connect(
            dsn,
            &schema,
            record_metadata().unwrap(),
            ModelGeneration(CHUNKS_GENERATION),
        )
        .await
        .expect("connect");
        txn!(s, { fsops::init_volume(&mut s).await }).unwrap();
        T {
            s,
            vol: format!("rover{tag}{}", std::process::id()),
        }
    }
    async fn view(&mut self, br: &str) -> View {
        let (s, vol) = (&self.s, &self.vol);
        txn!(s, { fsops::branch_view(s, vol, br).await }).unwrap()
    }
    /// A new file `name` with `data` (exclusive create).
    async fn put_new(&mut self, br: &str, name: &str, mode: u32, data: &[u8]) -> i64 {
        let v = self.view(br).await;
        let s = &mut self.s;
        txn!(s, {
            let i = fsops::create(s, &v, ROOT_INO, name, mode, 0, 0, true).await?;
            fsops::write(s, &v, i.ino, 0, data).await?;
            Ok::<_, BloomFsError>(i.ino)
        })
        .unwrap()
    }
    /// The rename-over save: write `data` to a new file `name.tmp`, rename it over `name`. Returns the new inode.
    async fn replace(&mut self, br: &str, name: &str, mode: u32, data: &[u8]) -> i64 {
        let tmp = format!("{name}.tmp");
        let ino = self.put_new(br, &tmp, mode, data).await;
        let v = self.view(br).await;
        let s = &mut self.s;
        txn!(s, { fsops::rename(s, &v, ROOT_INO, &tmp, ROOT_INO, name, false).await }).unwrap();
        ino
    }
    /// In place: write `data` at `off` of the existing file (`None` = append at the end).
    async fn write_at(&mut self, br: &str, name: &str, off: Option<u64>, data: &[u8]) {
        let v = self.view(br).await;
        let s = &mut self.s;
        txn!(s, {
            let i = fsops::lookup(s, &v, ROOT_INO, name).await?;
            fsops::write(s, &v, i.ino, off.unwrap_or(i.size as u64), data).await
        })
        .unwrap();
    }
    async fn stat(&mut self, br: &str, name: &str) -> bloom_fs_core::model::Inode {
        let v = self.view(br).await;
        let s = &self.s;
        txn!(s, { fsops::lookup(s, &v, ROOT_INO, name).await }).unwrap()
    }
    async fn cat(&mut self, br: &str, name: &str) -> Vec<u8> {
        let i = self.stat(br, name).await;
        let v = self.view(br).await;
        let s = &self.s;
        txn!(s, {
            let mut out = vec![];
            loop {
                let (d, eof) = fsops::read(s, &v, i.ino, out.len() as u64, 1 << 20).await?;
                out.extend(d);
                if eof {
                    break;
                }
            }
            Ok::<_, BloomFsError>(out)
        })
        .unwrap()
    }
    async fn fork(&mut self) {
        let s = &mut self.s;
        txn!(s, { fsops::create_branch(s, "main", "w").await }).unwrap();
    }
    /// Merge w (theirs) into main (ours); applied when there is no conflict.
    async fn merge(&mut self, lines: bool) -> Out {
        self.merge_mode(lines, false).await
    }
    async fn merge_mode(&mut self, lines: bool, union: bool) -> Out {
        let (s, vol) = (&mut self.s, self.vol.clone());
        let mut job = match txn!(s, { merge::begin(s, &vol, "w", "main", false).await }).unwrap() {
            Begin::Job(j) => *j,
            _ => panic!("both sides changed: a three-way merge expected"),
        };
        job.lines = lines;
        job.lines_union = union;
        let mut pl = merge::Planner::new(job.clone());
        loop {
            let out = txn!(s, { pl.step(s).await }).unwrap();
            if !pl.absorb(out).unwrap() {
                break;
            }
        }
        let conflicts: Vec<(String, String)> = pl
            .conflicts
            .iter()
            .map(|c| (c.name.clone(), c.reason.clone()))
            .collect();
        let out = Out {
            applied: conflicts.is_empty(),
            conflicts,
            lines_merged: pl.lines_merged,
            lines_refused: pl.lines_refused,
            lines_conflicts: pl.lines_conflicts,
            auto: pl.auto_resolved,
        };
        if !out.applied {
            txn!(s, { merge::abort(s, &job).await }).unwrap();
            return out;
        }
        let (work, mut pos) = (pl.work.clone(), (0usize, 0i64));
        while pos.0 < work.len() {
            pos = txn!(s, { merge::apply_step(s, &job, &work, pos).await }).unwrap();
        }
        txn!(s, { merge::finish(s, &job).await }).unwrap();
        out
    }
    async fn done(self) {
        self.s.drop_schema().await.unwrap();
    }
}
#[derive(Debug)]
struct Out {
    applied: bool,
    conflicts: Vec<(String, String)>,
    lines_merged: u64,
    lines_refused: u64,
    lines_conflicts: u64,
    auto: u64,
}

fn lines(n: usize) -> Vec<String> {
    (0..n).map(|k| format!("line {k}\n")).collect()
}
fn edit(n: usize, at: &[(usize, &str)]) -> Vec<u8> {
    let mut l = lines(n);
    for (k, s) in at {
        l[*k] = format!("{s}\n");
    }
    l.concat().into_bytes()
}
fn base(n: usize) -> Vec<u8> {
    lines(n).concat().into_bytes()
}

/// One side saves by rename-over, the other edits in place (both directions): with `lines` the contents merge into OURS' inode at the path (ours' new file, or the old file ours edited
/// in place), attributes three-way (theirs' new mode lands when ours kept the base mode). Without `lines`: the plain `delete vs modify`, nothing applied.
#[tokio::test(flavor = "current_thread")]
async fn rename_over_on_one_side_and_in_place_edit_on_the_other_merge_line_by_line() {
    let Some(dsn) = test_dsn() else { return };
    let mut t = T::new(&dsn, "one").await;
    t.put_new("main", "a.txt", 0o644, &base(20)).await;
    let b_ino = t.put_new("main", "b.txt", 0o644, &base(20)).await;
    t.fork().await;
    // a.txt: ours replaces it (line 3), theirs appends in place. b.txt: ours appends in place, theirs replaces it (line 5) with a new mode
    let a_ours = t.replace("main", "a.txt", 0o644, &edit(20, &[(3, "OURS 3")])).await;
    t.write_at("w", "a.txt", None, b"theirs tail\n").await;
    t.write_at("main", "b.txt", None, b"ours tail\n").await;
    t.replace("w", "b.txt", 0o755, &edit(20, &[(5, "THEIRS 5")])).await;
    let off = t.merge(false).await;
    assert!(!off.applied && off.lines_merged == 0, "{off:?}");
    assert_eq!(
        off.conflicts.iter().filter(|c| c.1 == "delete vs modify").count(),
        2,
        "without lines: the plain conflicts stay: {off:?}"
    );
    let on = t.merge(true).await;
    assert!(on.applied && on.lines_merged == 2 && on.lines_refused == 0, "{on:?}");
    let mut want_a = edit(20, &[(3, "OURS 3")]);
    want_a.extend_from_slice(b"theirs tail\n");
    let mut want_b = edit(20, &[(5, "THEIRS 5")]);
    want_b.extend_from_slice(b"ours tail\n");
    assert_eq!(
        String::from_utf8(t.cat("main", "a.txt").await).unwrap(),
        String::from_utf8(want_a.clone()).unwrap()
    );
    assert_eq!(
        String::from_utf8(t.cat("main", "b.txt").await).unwrap(),
        String::from_utf8(want_b.clone()).unwrap()
    );
    let (a, b) = (t.stat("main", "a.txt").await, t.stat("main", "b.txt").await);
    assert_eq!(
        (a.ino, a.size, a.nlink, a.mode & 0o7777),
        (a_ours, want_a.len() as i64, 1, 0o644),
        "a.txt: ours' new inode carries the result"
    );
    assert_eq!(
        (b.ino, b.size, b.nlink, b.mode & 0o7777),
        (b_ino, want_b.len() as i64, 1, 0o755),
        "b.txt: ours' (old, edited) inode carries the result, theirs' mode change lands"
    );
    t.done().await;
}

/// Both sides save by rename-over: non-overlapping edits merge into ours' new inode; without `lines` the name stays `both changed`.
#[tokio::test(flavor = "current_thread")]
async fn rename_over_on_both_sides_merges_line_by_line() {
    let Some(dsn) = test_dsn() else { return };
    let mut t = T::new(&dsn, "both").await;
    t.put_new("main", "c.txt", 0o644, &base(30)).await;
    t.fork().await;
    let ours = t.replace("main", "c.txt", 0o644, &edit(30, &[(2, "OURS 2")])).await;
    t.replace("w", "c.txt", 0o644, &edit(30, &[(25, "THEIRS 25")])).await;
    let off = t.merge(false).await;
    assert_eq!(
        off.conflicts,
        vec![("c.txt".to_string(), "both changed".to_string())],
        "without lines: {off:?}"
    );
    let on = t.merge(true).await;
    assert!(on.applied && on.lines_merged == 1, "{on:?}");
    assert_eq!(
        t.cat("main", "c.txt").await,
        edit(30, &[(2, "OURS 2"), (25, "THEIRS 25")])
    );
    assert_eq!(t.stat("main", "c.txt").await.ino, ours, "the name keeps ours' inode");
    t.done().await;
    // the union rule applies the same way: both sides appended a different line at the end (rename-over on both): plain lines refuses, union keeps ours then theirs
    let mut t = T::new(&dsn, "union").await;
    t.put_new("main", "CHANGELOG.md", 0o644, b"# Changelog\n\n- one\n")
        .await;
    t.fork().await;
    t.replace("main", "CHANGELOG.md", 0o644, b"# Changelog\n\n- one\n- ours two\n")
        .await;
    t.replace("w", "CHANGELOG.md", 0o644, b"# Changelog\n\n- one\n- theirs two\n")
        .await;
    let plain = t.merge(true).await;
    assert_eq!(
        plain.conflicts,
        vec![(
            "CHANGELOG.md".to_string(),
            "both modified lines: base 4(none) / ours 4 / theirs 4".to_string()
        )],
        "{plain:?}"
    );
    let u = t.merge_mode(true, true).await;
    assert!(u.applied && u.lines_merged == 1, "{u:?}");
    assert_eq!(
        t.cat("main", "CHANGELOG.md").await,
        b"# Changelog\n\n- one\n- ours two\n- theirs two\n".to_vec()
    );
    t.done().await;
}

/// Overlapping edits after rename-over are refused with the line ranges (both shapes: both replaced, one replaced + one in place); a binary file is refused as not text. Nothing is applied.
#[tokio::test(flavor = "current_thread")]
async fn rename_over_refusals_keep_the_line_merge_reasons() {
    let Some(dsn) = test_dsn() else { return };
    let mut t = T::new(&dsn, "refuse").await;
    t.put_new("main", "d.txt", 0o644, &base(20)).await;
    t.put_new("main", "e.txt", 0o644, &base(20)).await;
    t.put_new("main", "f.bin", 0o644, b"a\0\nb\nc\n").await;
    t.fork().await;
    t.replace("main", "d.txt", 0o644, &edit(20, &[(10, "OURS 10")])).await;
    t.replace("w", "d.txt", 0o644, &edit(20, &[(10, "THEIRS 10")])).await;
    t.write_at("main", "e.txt", Some(70), b"LINE 10\n").await; // in place, same length: line 11 (1-based)
    t.replace("w", "e.txt", 0o644, &edit(20, &[(10, "THEIRS 10")])).await;
    t.replace("main", "f.bin", 0o644, b"a\0\nB\nc\n").await;
    t.replace("w", "f.bin", 0o644, b"a\0\nb\nC\n").await;
    let before = (
        t.cat("main", "d.txt").await,
        t.cat("main", "e.txt").await,
        t.cat("main", "f.bin").await,
    );
    let on = t.merge(true).await;
    let mut got = on.conflicts.clone();
    got.sort();
    assert_eq!(
        got,
        vec![
            (
                "d.txt".to_string(),
                "both modified lines: base 11 / ours 11 / theirs 11".to_string()
            ),
            (
                "e.txt".to_string(),
                "both modified lines: base 11 / ours 11 / theirs 11".to_string()
            ),
            (
                "f.bin".to_string(),
                "both modified (not merged as text: contains NUL (binary))".to_string()
            ),
        ],
        "{on:?}"
    );
    assert!(
        !on.applied && on.lines_conflicts == 2 && on.lines_refused == 1,
        "{on:?}"
    );
    assert_eq!(
        (
            t.cat("main", "d.txt").await,
            t.cat("main", "e.txt").await,
            t.cat("main", "f.bin").await
        ),
        before,
        "a refused merge changes nothing"
    );
    t.done().await;
}

/// The same bytes (and attributes) on both sides after rename-over resolve, with and without `lines`; ours' inode stays.
#[tokio::test(flavor = "current_thread")]
async fn identical_rename_over_on_both_sides_resolves() {
    let Some(dsn) = test_dsn() else { return };
    for lines_on in [false, true] {
        let mut t = T::new(&dsn, if lines_on { "same1" } else { "same0" }).await;
        t.put_new("main", "g.txt", 0o644, &base(20)).await;
        t.put_new("main", "g.bin", 0o644, b"\0\x01\x02 binary").await;
        t.fork().await;
        let ours = t.replace("main", "g.txt", 0o644, &edit(20, &[(7, "SAME 7")])).await;
        t.replace("w", "g.txt", 0o644, &edit(20, &[(7, "SAME 7")])).await;
        let ours_bin = t.replace("main", "g.bin", 0o644, b"\0\x01\x02 binary v2").await;
        t.replace("w", "g.bin", 0o644, b"\0\x01\x02 binary v2").await;
        let r = t.merge(lines_on).await;
        assert!(
            r.applied && r.lines_merged == 0 && r.auto >= 2,
            "lines={lines_on}: {r:?}"
        );
        assert_eq!(t.cat("main", "g.txt").await, edit(20, &[(7, "SAME 7")]));
        assert_eq!(t.cat("main", "g.bin").await, b"\0\x01\x02 binary v2".to_vec());
        assert_eq!(
            (t.stat("main", "g.txt").await.ino, t.stat("main", "g.bin").await.ino),
            (ours, ours_bin)
        );
        t.done().await;
    }
}

/// Not the plain rename-over shape: the decision stays as without `lines`. A hard-linked file replaced on both sides is `both changed`; a file replaced by a symlink on one side and by a new
/// file on the other is `both changed`; a file replaced by a symlink on one side and edited in place on the other is `delete vs modify`.
#[tokio::test(flavor = "current_thread")]
async fn hard_links_symlinks_and_type_changes_keep_their_conflicts() {
    let Some(dsn) = test_dsn() else { return };
    let mut t = T::new(&dsn, "shape").await;
    let h = t.put_new("main", "h.txt", 0o644, &base(20)).await;
    {
        let v = t.view("main").await;
        let s = &mut t.s;
        txn!(s, { fsops::link(s, &v, h, ROOT_INO, "h2.txt").await }).unwrap();
    }
    t.put_new("main", "s.txt", 0o644, &base(20)).await;
    t.put_new("main", "u.txt", 0o644, &base(20)).await;
    t.fork().await;
    t.replace("main", "h.txt", 0o644, &edit(20, &[(1, "OURS 1")])).await;
    t.replace("w", "h.txt", 0o644, &edit(20, &[(15, "THEIRS 15")])).await;
    for (br, name) in [("main", "s.txt"), ("main", "u.txt")] {
        let v = t.view(br).await;
        let s = &mut t.s;
        txn!(s, {
            fsops::symlink(s, &v, ROOT_INO, "lnk.tmp", "elsewhere", 0, 0).await?;
            fsops::rename(s, &v, ROOT_INO, "lnk.tmp", ROOT_INO, name, false).await
        })
        .unwrap();
    }
    t.replace("w", "s.txt", 0o644, &edit(20, &[(15, "THEIRS 15")])).await;
    t.write_at("w", "u.txt", None, b"theirs tail\n").await;
    for lines_on in [false, true] {
        let r = t.merge(lines_on).await;
        let mut got = r.conflicts.clone();
        got.sort();
        assert!(
            !r.applied && r.lines_merged == 0 && r.lines_refused == 0 && r.lines_conflicts == 0,
            "lines={lines_on}: {r:?}"
        );
        assert!(
            got.contains(&("h.txt".to_string(), "both changed".to_string()))
                && got.contains(&("s.txt".to_string(), "both changed".to_string()))
                && got.iter().any(|c| c.1 == "delete vs modify"),
            "lines={lines_on}: {got:?}"
        );
    }
    t.done().await;
}
