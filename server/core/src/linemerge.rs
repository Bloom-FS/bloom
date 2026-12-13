//! Line-level 3-way text merge (opt-in: `MergeReq.lines`). Pure functions, no I/O: `merge3(base, ours, theirs)` merges two edits of the same text by diff3 over lines.
//!
//! Rules (git's `merge-file` semantics): hunks of the two sides that do not overlap and do not touch merge; the same change on both sides merges once; two different changes of the same or
//! of adjacent base lines conflict (no markers are ever produced: the caller refuses the whole merge and reports the hunk ranges). Text only: each version at most [`MAX_TEXT_BYTES`], no NUL byte,
//! valid UTF-8, no mixed line endings and one line-ending style across the three versions; anything else is [`Merge3::NotText`] and the caller keeps the plain "both modified" conflict.
//! The line diff is Myers' O(ND) algorithm over interned lines, bounded by [`MAX_EDIT_DISTANCE`] (a side that differs from the base by more than that many lines is not merged).
use std::collections::HashMap;

/// Largest version (base, ours or theirs) merged as text.
pub const MAX_TEXT_BYTES: usize = 1 << 20;
/// Most inserted plus deleted lines between the base and one side that the diff accepts (bounds the diff's memory: about D^2 * 2 bytes).
pub const MAX_EDIT_DISTANCE: usize = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotText {
    TooBig,
    Nul,
    NotUtf8,
    MixedEol,
    EolChanged,
    TooDifferent,
    AmbiguousAlignment,
}
impl NotText {
    #[must_use]
    pub fn describe(self) -> &'static str {
        match self {
            Self::TooBig => "larger than 1 MiB",
            Self::Nul => "contains NUL (binary)",
            Self::NotUtf8 => "not UTF-8",
            Self::MixedEol => "mixed line endings",
            Self::EolChanged => "line-ending style differs between the versions",
            Self::TooDifferent => "too many changed lines",
            Self::AmbiguousAlignment => "ambiguous line alignment (repeated lines)",
        }
    }
}

/// One conflicting region: half-open LINE ranges (0-based) in the base and in each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hunk {
    pub base: (usize, usize),
    pub ours: (usize, usize),
    pub theirs: (usize, usize),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Merge3 {
    /// The merged text; `identical` = how many regions both sides changed in exactly the same way (counted as auto-resolved).
    Clean {
        bytes: Vec<u8>,
        identical: usize,
        unions: usize,
    },
    Conflict(Vec<Hunk>),
    NotText(NotText),
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Eol {
    None,
    Lf,
    Crlf,
    Mixed,
}
fn eol(b: &[u8]) -> Eol {
    let (mut n, mut c) = (0usize, 0usize);
    for (i, &x) in b.iter().enumerate() {
        if x == b'\n' {
            n += 1;
            if i > 0 && b[i - 1] == b'\r' {
                c += 1;
            }
        }
    }
    if n == 0 {
        Eol::None
    } else if c == n {
        Eol::Crlf
    } else if c == 0 {
        Eol::Lf
    } else {
        Eol::Mixed
    }
}

/// Is `b` mergeable text on its own (size, NUL, UTF-8, mixed line endings)? Returns its line-ending style.
fn check(b: &[u8]) -> Result<Eol, NotText> {
    if b.len() > MAX_TEXT_BYTES {
        return Err(NotText::TooBig);
    }
    if b.contains(&0) {
        return Err(NotText::Nul);
    }
    if std::str::from_utf8(b).is_err() {
        return Err(NotText::NotUtf8);
    }
    let e = eol(b);
    if e == Eol::Mixed {
        return Err(NotText::MixedEol);
    }
    Ok(e)
}

/// Is this a text version (the cheap checks only)? Used by callers to decide before reading all three versions.
#[must_use]
pub fn is_text(b: &[u8]) -> Result<(), NotText> {
    check(b).map(|_| ())
}

/// Lines with their terminator (the last line may lack one: "x" and "x\n" are different lines, as in git).
fn lines(b: &[u8]) -> Vec<&[u8]> {
    let mut v = Vec::new();
    let mut s = 0;
    for (i, &x) in b.iter().enumerate() {
        if x == b'\n' {
            v.push(&b[s..=i]);
            s = i + 1;
        }
    }
    if s < b.len() {
        v.push(&b[s..]);
    }
    v
}

/// A changed region: base lines `a0..a1` were replaced by side lines `b0..b1`.
type Edit = (usize, usize, usize, usize);

/// Myers diff of two id sequences into hunks; `None` when the edit distance exceeds [`MAX_EDIT_DISTANCE`].
fn diff(a: &[u32], b: &[u32]) -> Option<Vec<Edit>> {
    let mut pre = 0;
    while pre < a.len() && pre < b.len() && a[pre] == b[pre] {
        pre += 1;
    }
    let mut suf = 0;
    while suf < a.len() - pre && suf < b.len() - pre && a[a.len() - 1 - suf] == b[b.len() - 1 - suf] {
        suf += 1;
    }
    let (a, b) = (&a[pre..a.len() - suf], &b[pre..b.len() - suf]);
    if a.is_empty() && b.is_empty() {
        return Some(vec![]);
    }
    if a.is_empty() {
        return Some(vec![(pre, pre, pre, pre + b.len())]);
    }
    if b.is_empty() {
        return Some(vec![(pre, pre + a.len(), pre, pre)]);
    }
    let (n, m) = (a.len() as isize, b.len() as isize);
    let max = (n + m).min(MAX_EDIT_DISTANCE as isize);
    let mut v = vec![0isize; (2 * max + 3) as usize];
    let off = max + 1;
    let idx = |k: isize| (k + off) as usize;
    // trace[d] = the furthest-reaching x for the diagonals -d..=d AFTER step d
    let mut trace: Vec<Vec<i32>> = Vec::new();
    let mut found = None;
    'outer: for d in 0..=max {
        for k in (-d..=d).step_by(2) {
            let mut x = if k == -d || (k != d && v[idx(k - 1)] < v[idx(k + 1)]) {
                v[idx(k + 1)]
            } else {
                v[idx(k - 1)] + 1
            };
            let mut y = x - k;
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            v[idx(k)] = x;
            if x >= n && y >= m {
                found = Some(d);
                trace.push((-d..=d).map(|kk| v[idx(kk)] as i32).collect());
                break 'outer;
            }
        }
        trace.push((-d..=d).map(|kk| v[idx(kk)] as i32).collect());
    }
    let dmax = found?;
    // backtrack: single-line edits (ax, by, is_insert) in descending order
    let mut edits: Vec<(usize, usize, bool)> = Vec::new();
    let (mut x, mut y) = (n, m);
    for d in (1..=dmax).rev() {
        let k = x - y;
        let prev = &trace[(d - 1) as usize];
        let get = |kk: isize| prev[(kk + (d - 1)) as usize] as isize;
        let prev_k = if k == -d || (k != d && get(k - 1) < get(k + 1)) {
            k + 1
        } else {
            k - 1
        };
        let (px, py) = (get(prev_k), get(prev_k) - prev_k);
        if prev_k == k + 1 {
            edits.push((px as usize, py as usize, true));
        } else {
            edits.push((px as usize, py as usize, false));
        }
        x = px;
        y = py;
    }
    edits.reverse();
    let mut out: Vec<Edit> = Vec::new();
    for (ax, by, ins) in edits {
        let (ax, by) = (ax + pre, by + pre);
        match out.last_mut() {
            Some(h) if h.1 == ax && h.3 == by => {
                if ins {
                    h.3 += 1;
                } else {
                    h.1 += 1;
                }
            }
            _ => out.push(if ins {
                (ax, ax, by, by + 1)
            } else {
                (ax, ax + 1, by, by)
            }),
        }
    }
    Some(out)
}

/// The diff of `a` to `b` read two ways: forward, and backward (diff of the reversed sequences, mapped back). With repeated lines several minimal alignments exist and the two can differ;
/// `merge3` runs the merge under both readings and refuses when they give different results (git guesses with heuristics). `None` = too different.
fn diff_both(a: &[u32], b: &[u32]) -> Option<(Vec<Edit>, Vec<Edit>)> {
    let fwd = diff(a, b)?;
    let (ra, rb): (Vec<u32>, Vec<u32>) = (a.iter().rev().copied().collect(), b.iter().rev().copied().collect());
    let bwd = diff(&ra, &rb)?;
    let (la, lb) = (a.len(), b.len());
    let mut back: Vec<Edit> = bwd
        .into_iter()
        .map(|(a0, a1, b0, b1)| (la - a1, la - a0, lb - b1, lb - b0))
        .collect();
    back.reverse();
    Some((fwd, back))
}

fn intern<'a>(tab: &mut HashMap<&'a [u8], u32>, ls: &[&'a [u8]]) -> Vec<u32> {
    ls.iter()
        .map(|l| {
            let n = tab.len() as u32;
            *tab.entry(l).or_insert(n)
        })
        .collect()
}

/// 3-way merge of `ours` and `theirs`, both derived from `base` (plain: two different insertions at the same point conflict).
#[must_use]
pub fn merge3(base: &[u8], ours: &[u8], theirs: &[u8]) -> Merge3 {
    merge3_opts(base, ours, theirs, false)
}

/// `merge3`, optionally with the UNION rule (`union`): when both sides only INSERT lines at the same base position and touch no base line, keep both insertions, ours first then theirs
/// (git's `merge=union` for that case); every other overlap is still a conflict.
#[must_use]
pub fn merge3_opts(base: &[u8], ours: &[u8], theirs: &[u8], union: bool) -> Merge3 {
    let mut styles = vec![];
    for v in [base, ours, theirs] {
        match check(v) {
            Ok(e) => {
                if e != Eol::None {
                    styles.push(e == Eol::Crlf);
                }
            }
            Err(r) => return Merge3::NotText(r),
        }
    }
    if styles.iter().any(|s| *s != styles[0]) {
        return Merge3::NotText(NotText::EolChanged);
    }
    if ours == theirs {
        return Merge3::Clean {
            bytes: ours.to_vec(),
            identical: 1,
            unions: 0,
        };
    }
    if ours == base {
        return Merge3::Clean {
            bytes: theirs.to_vec(),
            identical: 0,
            unions: 0,
        };
    }
    if theirs == base {
        return Merge3::Clean {
            bytes: ours.to_vec(),
            identical: 0,
            unions: 0,
        };
    }
    let (bl, ol, tl) = (lines(base), lines(ours), lines(theirs));
    let mut tab = HashMap::new();
    let (bi, oi, ti) = (intern(&mut tab, &bl), intern(&mut tab, &ol), intern(&mut tab, &tl));
    let (Some((ho, hob)), Some((ht, htb))) = (diff_both(&bi, &oi), diff_both(&bi, &ti)) else {
        return Merge3::NotText(NotText::TooDifferent);
    };
    let fwd = combine(&bl, &ol, &tl, &ho, &ht, ours.len().max(theirs.len()), union);
    if ho != hob || ht != htb {
        // repeated lines: another minimal alignment exists. The merge must not depend on which one is picked.
        let bwd = combine(&bl, &ol, &tl, &hob, &htb, ours.len().max(theirs.len()), union);
        let same = match (&fwd.0, &bwd.0) {
            (Some(x), Some(y)) => x == y,
            (None, None) => true,
            _ => false,
        };
        if !same {
            return Merge3::NotText(NotText::AmbiguousAlignment);
        }
    }
    match fwd {
        (Some(bytes), _, identical, unions) => Merge3::Clean {
            bytes,
            identical,
            unions,
        },
        (None, conflicts, _, _) => Merge3::Conflict(conflicts),
    }
}

/// diff3 over the hunks of the two sides. Returns (merged bytes when no conflict, the conflicts, how many regions both sides changed identically).
fn combine(
    bl: &[&[u8]],
    ol: &[&[u8]],
    tl: &[&[u8]],
    ho: &[Edit],
    ht: &[Edit],
    cap: usize,
    union: bool,
) -> (Option<Vec<u8>>, Vec<Hunk>, usize, usize) {
    let (mut out, mut conflicts, mut identical, mut unions) = (Vec::with_capacity(cap), Vec::new(), 0usize, 0usize);
    let (mut bpos, mut i, mut j) = (0usize, 0usize, 0usize);
    let (mut od, mut td) = (0isize, 0isize); // side line index = base line index + delta, for the part of the base already passed
    let put = |out: &mut Vec<u8>, ls: &[&[u8]]| {
        for l in ls {
            out.extend_from_slice(l);
        }
    };
    while i < ho.len() || j < ht.len() {
        // start a group with the hunk that begins first (ours on ties), then absorb every hunk of either side that overlaps or touches the group
        let gs;
        let mut ge;
        let (mut gi, mut gj) = (i, j);
        if j >= ht.len() || (i < ho.len() && ho[i].0 <= ht[j].0) {
            gs = ho[i].0;
            ge = ho[i].1;
            gi += 1;
        } else {
            gs = ht[j].0;
            ge = ht[j].1;
            gj += 1;
        }
        loop {
            let mut grew = false;
            while gi < ho.len() && ho[gi].0 <= ge {
                ge = ge.max(ho[gi].1);
                gi += 1;
                grew = true;
            }
            while gj < ht.len() && ht[gj].0 <= ge {
                ge = ge.max(ht[gj].1);
                gj += 1;
                grew = true;
            }
            if !grew {
                break;
            }
        }
        let (go, gt) = (&ho[i..gi], &ht[j..gj]);
        put(&mut out, &bl[bpos..gs]);
        let apply = |hs: &[Edit], side: &[&[u8]]| -> Vec<u8> {
            let mut o = Vec::new();
            let mut cur = gs;
            for h in hs {
                put(&mut o, &bl[cur..h.0]);
                put(&mut o, &side[h.2..h.3]);
                cur = h.1;
            }
            put(&mut o, &bl[cur..ge]);
            o
        };
        let delta = |hs: &[Edit]| -> isize { hs.iter().map(|h| (h.3 - h.2) as isize - (h.1 - h.0) as isize).sum() };
        if gt.is_empty() {
            out.extend(apply(go, &ol));
        } else if go.is_empty() {
            out.extend(apply(gt, &tl));
        } else {
            let (ot, tt) = (apply(go, &ol), apply(gt, &tl));
            if ot == tt {
                identical += 1;
                out.extend(ot);
            } else if union && gs == ge && go.len() == 1 && gt.len() == 1 {
                unions += 1;
                out.extend(ot);
                out.extend(tt);
            }
            // both only inserted, at the same point
            else {
                let (os, ts) = ((gs as isize + od) as usize, (gs as isize + td) as usize);
                let (oe, te) = (
                    (ge as isize + od + delta(go)) as usize,
                    (ge as isize + td + delta(gt)) as usize,
                );
                conflicts.push(Hunk {
                    base: (gs, ge),
                    ours: (os, oe),
                    theirs: (ts, te),
                });
            }
        }
        od += delta(go);
        td += delta(gt);
        bpos = ge;
        i = gi;
        j = gj;
    }
    put(&mut out, &bl[bpos..]);
    if conflicts.is_empty() {
        (Some(out), conflicts, identical, unions)
    } else {
        (None, conflicts, identical, unions)
    }
}

fn range(r: (usize, usize)) -> String {
    if r.0 == r.1 {
        format!("{}(none)", r.0 + 1)
    } else if r.1 - r.0 == 1 {
        format!("{}", r.0 + 1)
    } else {
        format!("{}-{}", r.0 + 1, r.1)
    }
}
/// The conflict report: 1-based inclusive line ranges, at most 5 hunks listed ("none" = an empty range at that line, a pure insertion or deletion).
#[must_use]
pub fn describe(hunks: &[Hunk]) -> String {
    let mut s = String::from("both modified lines: ");
    for (k, h) in hunks.iter().take(5).enumerate() {
        if k > 0 {
            s.push_str("; ");
        }
        s.push_str(&format!(
            "base {} / ours {} / theirs {}",
            range(h.base),
            range(h.ours),
            range(h.theirs)
        ));
    }
    if hunks.len() > 5 {
        s.push_str(&format!("; +{} more", hunks.len() - 5));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }
    fn txt(ls: &[String]) -> Vec<u8> {
        ls.concat().into_bytes()
    }
    fn clean(b: &[u8], o: &[u8], t: &[u8]) -> Vec<u8> {
        match merge3(b, o, t) {
            Merge3::Clean { bytes, .. } => bytes,
            other => panic!("expected clean, got {other:?}"),
        }
    }

    #[test]
    fn disjoint_edits_merge() {
        let b = b"a\nb\nc\nd\ne\n";
        let o = b"a\nB\nc\nd\ne\n";
        let t = b"a\nb\nc\nd\nE\n";
        assert_eq!(clean(b, o, t), b"a\nB\nc\nd\nE\n");
    }
    #[test]
    fn same_line_different_edit_conflicts_and_reports_ranges() {
        let b = b"a\nb\nc\n";
        let o = b"a\nX\nc\n";
        let t = b"a\nY\nc\n";
        match merge3(b, o, t) {
            Merge3::Conflict(h) => {
                assert_eq!(h.len(), 1);
                assert_eq!(h[0].base, (1, 2));
                assert_eq!(describe(&h), "both modified lines: base 2 / ours 2 / theirs 2");
            }
            o => panic!("{o:?}"),
        }
    }
    #[test]
    fn adjacent_edits_conflict_like_git() {
        let b = b"a\nb\nc\nd\n";
        let o = b"a\nB\nc\nd\n";
        let t = b"a\nb\nC\nd\n";
        assert!(matches!(merge3(b, o, t), Merge3::Conflict(_)));
    }
    #[test]
    fn identical_edits_merge_once() {
        let b = b"a\nb\nc\n";
        let o = b"a\nX\nc\n";
        let t = b"a\nX\nc\nd\n";
        // same change of line 2 on both sides, theirs also appends a line (a separate, non-touching hunk)
        match merge3(b, o, t) {
            Merge3::Clean { bytes, identical, .. } => {
                assert_eq!(bytes, b"a\nX\nc\nd\n");
                assert_eq!(identical, 1);
            }
            o => panic!("{o:?}"),
        }
    }
    #[test]
    fn insertions_at_the_same_point_conflict_unless_identical() {
        let b = b"a\nb\n";
        assert!(matches!(merge3(b, b"a\nx\nb\n", b"a\ny\nb\n"), Merge3::Conflict(_)));
        assert_eq!(clean(b, b"a\nx\nb\n", b"a\nx\nb\n"), b"a\nx\nb\n");
    }
    #[test]
    fn changelog_style_appends_at_top_and_bottom_merge() {
        let b = b"# Changelog\n\n## 1.0\n- first\n";
        let o = b"# Changelog\n\n## 1.1\n- ours\n\n## 1.0\n- first\n";
        let t = b"# Changelog\n\n## 1.0\n- first\n- theirs tail\n";
        assert_eq!(
            clean(b, o, t),
            b"# Changelog\n\n## 1.1\n- ours\n\n## 1.0\n- first\n- theirs tail\n"
        );
    }
    #[test]
    fn delete_vs_edit_of_the_same_line_conflicts_delete_vs_far_edit_merges() {
        let b = b"1\n2\n3\n4\n5\n";
        assert!(matches!(
            merge3(b, b"1\n3\n4\n5\n", b"1\nX\n3\n4\n5\n"),
            Merge3::Conflict(_)
        ));
        assert_eq!(clean(b, b"1\n3\n4\n5\n", b"1\n2\n3\n4\nX\n"), b"1\n3\n4\nX\n");
    }
    #[test]
    fn not_text_cases() {
        assert_eq!(merge3(b"a\0\n", b"a\0b\n", b"a\0c\n"), Merge3::NotText(NotText::Nul));
        assert_eq!(merge3(b"a\n", b"a\xff\n", b"a\n"), Merge3::NotText(NotText::NotUtf8));
        assert_eq!(
            merge3(b"a\nb\n", b"a\r\nb\n", b"a\nb\nc\n"),
            Merge3::NotText(NotText::MixedEol)
        );
        assert_eq!(
            merge3(b"a\nb\n", b"a\r\nb\r\n", b"a\nb\nc\n"),
            Merge3::NotText(NotText::EolChanged)
        );
        let big = vec![b'x'; MAX_TEXT_BYTES + 1];
        assert_eq!(merge3(&big, b"x\n", b"y\n"), Merge3::NotText(NotText::TooBig));
    }
    #[test]
    fn crlf_files_merge_when_all_three_are_crlf() {
        let r = merge3(
            b"a\r\nb\r\nc\r\nd\r\ne\r\n",
            b"A\r\nb\r\nc\r\nd\r\ne\r\n",
            b"a\r\nb\r\nc\r\nd\r\nE\r\n",
        );
        assert_eq!(
            r,
            Merge3::Clean {
                bytes: b"A\r\nb\r\nc\r\nd\r\nE\r\n".to_vec(),
                identical: 0,
                unions: 0
            }
        );
    }
    #[test]
    fn missing_final_newline_is_a_change_of_that_line() {
        // ours appends a newline to the last line, theirs edits an earlier line: merges; both touching the last line differently conflicts
        assert_eq!(clean(b"a\nb\nc", b"a\nb\nc\n", b"A\nb\nc"), b"A\nb\nc\n");
        assert!(matches!(
            merge3(b"a\nb\nc", b"a\nb\nc\n", b"a\nb\nC"),
            Merge3::Conflict(_)
        ));
    }
    #[test]
    fn too_different_is_refused_not_mangled() {
        let b: Vec<u8> = (0..5000).map(|i| format!("b{i}\n")).collect::<String>().into_bytes();
        let o: Vec<u8> = (0..5000).map(|i| format!("o{i}\n")).collect::<String>().into_bytes();
        assert_eq!(merge3(&b, &o, b"x\n"), Merge3::NotText(NotText::TooDifferent));
    }

    /// Reference model: base of unique lines; each side replaces / inserts / deletes in its OWN set of disjoint, non-adjacent regions. The merge must equal both scripts applied.
    #[test]
    fn property_disjoint_regions_merge_to_both_edits() {
        let mut r = Rng(0x9E37_79B9_7F4A_7C15);
        for case in 0..3000 {
            let n = 10 + r.below(60);
            let base: Vec<String> = (0..n).map(|k| format!("line {k}\n")).collect();
            // choose region starts with a gap of at least 2 unchanged lines between any two regions (of either side), assign each region to a side
            let mut regions: Vec<(usize, usize, usize)> = vec![]; // (start, end(excl), side)
            let mut p = 1 + r.below(3);
            while p < n {
                let len = 1 + r.below(3).min(n - p);
                let end = (p + len).min(n);
                regions.push((p, end, r.below(2)));
                p = end + 2 + r.below(4);
            }
            let (mut o, mut t, mut expect) = (vec![], vec![], vec![]);
            let mut cur = 0;
            for (k, &(s, e, side)) in regions.iter().enumerate() {
                for l in &base[cur..s] {
                    o.push(l.clone());
                    t.push(l.clone());
                    expect.push(l.clone());
                }
                let repl: Vec<String> = match r.below(3) {
                    0 => vec![],
                    1 => vec![format!("new {case}-{k}\n")],
                    _ => (0..1 + r.below(3)).map(|q| format!("new {case}-{k}-{q}\n")).collect(),
                };
                for l in &base[s..e] {
                    if side == 0 {
                        t.push(l.clone());
                    } else {
                        o.push(l.clone());
                    }
                }
                if side == 0 {
                    o.extend(repl.iter().cloned());
                } else {
                    t.extend(repl.iter().cloned());
                }
                expect.extend(repl);
                cur = e;
            }
            for l in &base[cur..] {
                o.push(l.clone());
                t.push(l.clone());
                expect.push(l.clone());
            }
            let got = merge3(&txt(&base), &txt(&o), &txt(&t));
            match got {
                Merge3::Clean { bytes, .. } => assert_eq!(bytes, txt(&expect), "case {case}"),
                other => panic!("case {case}: {other:?}\nbase {base:?}\nours {o:?}\ntheirs {t:?}"),
            }
        }
    }

    /// Overlapping or touching regions with DIFFERENT content on the two sides must conflict; with identical content they merge.
    #[test]
    fn property_overlap_conflicts_and_identical_merges() {
        let mut r = Rng(0xD1B5_4A32_D192_ED03);
        for case in 0..3000 {
            let n = 8 + r.below(40);
            let base: Vec<String> = (0..n).map(|k| format!("line {k}\n")).collect();
            let s = 1 + r.below(n - 4);
            let len = 1 + r.below(3);
            let e = (s + len).min(n - 1);
            let (so, eo) = (s, e);
            // theirs region overlaps or touches ours: start within [s-1, e], end >= start
            let st = (s.saturating_sub(1) + r.below(e - s.saturating_sub(1) + 1)).max(1);
            let et = (st + 1 + r.below(3)).min(n - 1).max(st);
            let (mut o, mut t) = (base.clone(), base.clone());
            let ro: Vec<String> = vec![format!("ours {case}\n")];
            let rt: Vec<String> = if r.below(4) == 0 {
                ro.clone()
            } else {
                vec![format!("theirs {case}\n")]
            };
            o.splice(so..eo, ro.clone());
            t.splice(st..et, rt.clone());
            let same_edit = (so, eo) == (st, et) && ro == rt;
            let got = merge3(&txt(&base), &txt(&o), &txt(&t));
            if same_edit {
                assert!(
                    matches!(got, Merge3::Clean { .. }),
                    "case {case}: identical edit must merge: {got:?}"
                );
            } else if o == t {
                assert!(matches!(got, Merge3::Clean { .. }));
            } else {
                assert!(
                    matches!(got, Merge3::Conflict(_)),
                    "case {case}: overlapping/touching different edits must conflict: {got:?}\nbase {base:?}\nours {o:?}\ntheirs {t:?}"
                );
            }
        }
    }

    /// Chaos: arbitrary random edits on both sides (duplicate lines allowed). Whatever the result: a Clean merge must contain every line the two sides added exactly as often as the sides
    /// added them relative to the base (conservation), and merge3(b, x, b) == x == merge3(b, b, x).
    #[test]
    fn property_conservation_and_trivial_sides() {
        let mut r = Rng(0xA076_1D64_78BD_642F);
        for case in 0..2000 {
            let n = 5 + r.below(30);
            let base: Vec<String> = (0..n).map(|_| format!("w{}\n", r.below(6))).collect();
            let edit = |r: &mut Rng, b: &Vec<String>| -> Vec<String> {
                let mut v = b.clone();
                for _ in 0..1 + r.below(3) {
                    let at = r.below(v.len() + 1);
                    match r.below(3) {
                        0 if at < v.len() => {
                            v.remove(at);
                        }
                        1 => v.insert(at, format!("w{}\n", r.below(6))),
                        _ => {
                            if at < v.len() {
                                v[at] = format!("x{}\n", r.below(6));
                            }
                        }
                    }
                }
                v
            };
            let (o, t) = (edit(&mut r, &base), edit(&mut r, &base));
            let (b, ob, tb) = (txt(&base), txt(&o), txt(&t));
            assert_eq!(clean(&b, &ob, &b), ob, "case {case}");
            assert_eq!(clean(&b, &b, &tb), tb, "case {case}");
            assert_eq!(clean(&b, &ob, &ob), ob, "case {case}");
            if let Merge3::Clean { bytes, .. } = merge3(&b, &ob, &tb) {
                // every "x" line (only edits create them) of the result comes from ours or theirs
                let res = String::from_utf8(bytes).unwrap();
                for l in res.lines().filter(|l| l.starts_with('x')) {
                    assert!(
                        ob.windows(l.len()).any(|w| w == l.as_bytes())
                            || tb.windows(l.len()).any(|w| w == l.as_bytes()),
                        "case {case}: invented {l}"
                    );
                }
            }
        }
    }

    /// Differential oracle against `git merge-file -p --diff3` (skipped when git is missing). Family A: lines are unique, edits arbitrary (overlapping, touching or disjoint): git and this
    /// module must agree on clean-vs-conflict and, when clean, byte for byte. Family B: heavy duplicate lines (diff alignment is ambiguous, git uses extra heuristics): a clean result
    /// of ours must equal git's when git is clean too, and ours may merge where git conflicts in at most 2% of the cases; an alignment-dependent merge is refused (`AmbiguousAlignment`). Set LM_DIFF_OUT=<file> to get the counts written there.
    #[test]
    fn differential_vs_git_merge_file() {
        use std::process::Command;
        if Command::new("git").arg("--version").output().is_err() {
            eprintln!("git missing: differential skipped");
            return;
        }
        let dir = std::env::temp_dir().join(format!("lm-diff-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let run_git = |b: &[u8], o: &[u8], t: &[u8]| -> (i32, Vec<u8>) {
            for (n, d) in [("base", b), ("ours", o), ("theirs", t)] {
                std::fs::write(dir.join(n), d).unwrap();
            }
            let out = Command::new("git")
                .current_dir(&dir)
                .args(["merge-file", "-p", "--diff3", "ours", "base", "theirs"])
                .output()
                .unwrap();
            (out.status.code().unwrap_or(-1), out.stdout)
        };
        let mut r = Rng(0xC0FF_EE12_3456_789B);
        let (
            mut agree_clean,
            mut agree_conflict,
            mut ours_conflict_git_clean,
            mut ours_clean_git_conflict,
            mut bytes_differ,
        ) = (0, 0, 0, 0, 0);
        let (mut b_agree, mut b_div_clean_conflict, mut b_div_conflict_clean, mut b_bytes_differ, mut b_ambiguous) =
            (0, 0, 0, 0, 0);
        let mut first_bad: Vec<String> = vec![];
        for case in 0..2400 {
            let family_b = case >= 1700;
            let n = 6 + r.below(40);
            let base: Vec<String> = (0..n)
                .map(|k| {
                    if family_b {
                        format!("w{}\n", r.below(5))
                    } else {
                        format!("line {k}\n")
                    }
                })
                .collect();
            let mut edit = |r: &mut Rng, tag: &str| -> Vec<String> {
                let mut v = base.clone();
                for q in 0..1 + r.below(4) {
                    let at = r.below(v.len() + 1);
                    match r.below(3) {
                        0 if at < v.len() => {
                            v.remove(at);
                        }
                        1 => v.insert(
                            at,
                            if family_b {
                                format!("w{}\n", r.below(5))
                            } else {
                                format!("{tag} {case}-{q}\n")
                            },
                        ),
                        _ => {
                            if at < v.len() {
                                v[at] = if family_b {
                                    format!("w{}\n", r.below(5))
                                } else {
                                    format!("{tag} {case}-{q}\n")
                                };
                            }
                        }
                    }
                }
                v
            };
            let (o, t) = (edit(&mut r, "o"), edit(&mut r, "t"));
            let (b, ob, tb) = (txt(&base), txt(&o), txt(&t));
            let (code, gout) = run_git(&b, &ob, &tb);
            assert!(code >= 0 && code < 255, "git failed on case {case}: {code}");
            let mine = merge3(&b, &ob, &tb);
            match (&mine, code == 0, family_b) {
                (Merge3::Clean { bytes, .. }, true, false) => {
                    if *bytes == gout {
                        agree_clean += 1;
                    } else {
                        bytes_differ += 1;
                        if first_bad.len() < 3 {
                            first_bad.push(format!("A case {case}: bytes differ\nbase {base:?}\nours {o:?}\ntheirs {t:?}\nmine {:?}\ngit {:?}", String::from_utf8_lossy(bytes), String::from_utf8_lossy(&gout)));
                        }
                    }
                }
                (Merge3::Conflict(_), false, false) => agree_conflict += 1,
                (Merge3::Conflict(_), true, false) => {
                    ours_conflict_git_clean += 1;
                    if first_bad.len() < 3 {
                        first_bad.push(format!(
                            "A case {case}: ours conflict, git clean\nbase {base:?}\nours {o:?}\ntheirs {t:?}"
                        ));
                    }
                }
                (Merge3::Clean { .. }, false, false) => {
                    ours_clean_git_conflict += 1;
                    if first_bad.len() < 3 {
                        first_bad.push(format!(
                            "A case {case}: ours clean, git conflict\nbase {base:?}\nours {o:?}\ntheirs {t:?}"
                        ));
                    }
                }
                (Merge3::Clean { bytes, .. }, true, true) => {
                    if *bytes == gout {
                        b_agree += 1;
                    } else {
                        b_bytes_differ += 1;
                    }
                }
                (Merge3::Conflict(_), false, true) => b_agree += 1,
                (Merge3::Clean { .. }, false, true) => b_div_clean_conflict += 1,
                (Merge3::Conflict(_), true, true) => b_div_conflict_clean += 1,
                (Merge3::NotText(NotText::AmbiguousAlignment), _, true) => b_ambiguous += 1, // refused: the merge depended on the alignment of repeated lines (conservative)
                (Merge3::NotText(x), _, _) => panic!("case {case}: unexpected NotText {x:?}"),
            }
        }
        let summary = format!(
            "family A (unique lines, 1700 cases): agree_clean {agree_clean}, agree_conflict {agree_conflict}, ours_conflict_git_clean {ours_conflict_git_clean}, ours_clean_git_conflict {ours_clean_git_conflict}, bytes_differ {bytes_differ}\nfamily B (duplicate lines, 700 cases): agree {b_agree}, ours_clean_git_conflict {b_div_clean_conflict}, ours_conflict_git_clean {b_div_conflict_clean}, bytes_differ_both_clean {b_bytes_differ}, refused_as_ambiguous {b_ambiguous}\n"
        );
        if let Ok(p) = std::env::var("LM_DIFF_OUT") {
            std::fs::write(p, &summary).unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            ours_clean_git_conflict == 0 && bytes_differ == 0 && ours_conflict_git_clean == 0,
            "family A disagrees with git:\n{summary}\n{}",
            first_bad.join("\n---\n")
        );
        // family B (repeated lines): when both merge the bytes MUST be equal; ours merging where git conflicts is tolerated up to 2% (git is stricter about where an insertion of a line equal to its neighbour sits)
        assert!(
            b_bytes_differ == 0 && b_div_clean_conflict * 50 <= 700,
            "family B: different bytes, or too many merges where git conflicts:\n{summary}"
        );
    }

    fn clean_u(b: &[u8], o: &[u8], t: &[u8]) -> (Vec<u8>, usize) {
        match merge3_opts(b, o, t, true) {
            Merge3::Clean { bytes, unions, .. } => (bytes, unions),
            other => panic!("expected clean, got {other:?}"),
        }
    }
    #[test]
    fn union_appends_at_the_end_ours_then_theirs() {
        let b = b"# Changelog\n\n- one\n";
        let o = b"# Changelog\n\n- one\n- ours two\n";
        let t = b"# Changelog\n\n- one\n- theirs two\n- theirs three\n";
        assert!(matches!(merge3(b, o, t), Merge3::Conflict(_)), "plain stays a conflict");
        let (m, u) = clean_u(b, o, t);
        assert_eq!(m, b"# Changelog\n\n- one\n- ours two\n- theirs two\n- theirs three\n");
        assert_eq!(u, 1);
    }
    #[test]
    fn union_init_exports_and_readme_lists() {
        let b = b"from .core import Core\n__all__ = [\n    \"Core\",\n]\n";
        let o = b"from .core import Core\nfrom .a import A\n__all__ = [\n    \"Core\",\n]\n";
        let t = b"from .core import Core\nfrom .b import B\n__all__ = [\n    \"Core\",\n]\n";
        let (m, _) = clean_u(b, o, t);
        assert_eq!(
            m,
            b"from .core import Core\nfrom .a import A\nfrom .b import B\n__all__ = [\n    \"Core\",\n]\n"
        );
        // both add the last item of a list: the new items are insertions before the closing bracket at the same point: kept, ours first
        let o2 = b"from .core import Core\n__all__ = [\n    \"Core\",\n    \"A\",\n]\n";
        let t2 = b"from .core import Core\n__all__ = [\n    \"Core\",\n    \"B\",\n]\n";
        let (m2, _) = clean_u(b, o2, t2);
        assert_eq!(
            m2,
            b"from .core import Core\n__all__ = [\n    \"Core\",\n    \"A\",\n    \"B\",\n]\n"
        );
    }
    #[test]
    fn union_does_not_touch_other_conflicts_and_keeps_identical_once() {
        // same line edited differently: still a conflict with union
        assert!(matches!(
            merge3_opts(b"a\nb\nc\n", b"a\nX\nc\n", b"a\nY\nc\n", true),
            Merge3::Conflict(_)
        ));
        // an insertion next to a replaced line (touching) is not a same-point pure insertion: conflict
        assert!(matches!(
            merge3_opts(b"a\nb\nc\n", b"a\nnew\nb\nc\n", b"a\nB\nc\n", true),
            Merge3::Conflict(_)
        ));
        // identical insertions merge once, not twice
        let (m, u) = clean_u(b"a\nb\n", b"a\nx\nb\n", b"a\nx\nb\n");
        assert_eq!(m, b"a\nx\nb\n");
        assert_eq!(u, 0);
        // a missing final newline in the base makes the last line a changed line: appends there conflict even with union
        assert!(matches!(
            merge3_opts(b"a\nb", b"a\nb\nours\n", b"a\nb\ntheirs\n", true),
            Merge3::Conflict(_)
        ));
    }
    #[test]
    fn union_is_idempotent_for_a_reforked_side() {
        let b = b"x\ny\n";
        let o = b"x\ny\nO\n";
        let t = b"x\ny\nT\n";
        let (m, _) = clean_u(b, o, t); // main now holds both; a worker re-forked from main and appending nothing new merges to the same text
        assert_eq!(m, b"x\ny\nO\nT\n");
        let (m2, u2) = clean_u(&m, &m, &m);
        assert_eq!(m2, m);
        assert_eq!(u2, 0);
        // merge order decides the order of the two blocks (documented): theirs-first when the roles swap
        let (m3, _) = clean_u(b, t, o);
        assert_eq!(m3, b"x\ny\nT\nO\n");
    }
    /// Differential vs `git merge-file -p --union`: both sides only INSERT unique lines at random points at least 3 base lines apart (often the same point, the beginning and the end included): the union output must equal git's
    /// byte for byte; with the plain rule we must conflict exactly where git (non-union) conflicts. Set LM_UNION_OUT=<file> for the counts.
    #[test]
    fn union_differential_vs_git_merge_file() {
        use std::process::Command;
        if Command::new("git").arg("--version").output().is_err() {
            eprintln!("git missing: skipped");
            return;
        }
        let dir = std::env::temp_dir().join(format!("lm-union-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let run_git = |flag: &str, b: &[u8], o: &[u8], t: &[u8]| -> (i32, Vec<u8>) {
            for (n, d) in [("base", b), ("ours", o), ("theirs", t)] {
                std::fs::write(dir.join(n), d).unwrap();
            }
            let out = Command::new("git")
                .current_dir(&dir)
                .args(["merge-file", "-p", flag, "ours", "base", "theirs"])
                .output()
                .unwrap();
            (out.status.code().unwrap_or(-1), out.stdout)
        };
        let mut r = Rng(0x0DDB_1A5E_5BAD_5EED);
        let (mut same_point, mut agree_union, mut plain_agree, mut skipped, mut bad) = (0, 0, 0, 0, vec![]);
        for case in 0..4000 {
            let n = 4 + r.below(40);
            let base: Vec<String> = (0..n).map(|k| format!("line {k}\n")).collect();
            let ins = |r: &mut Rng, tag: &str| -> (Vec<String>, Vec<usize>) {
                let mut v = base.clone();
                let mut raw: Vec<usize> = (0..1 + r.below(3)).map(|_| r.below(n + 1)).collect();
                raw.sort_unstable();
                raw.dedup();
                // insertion points at least 6 base lines apart: git coalesces conflict regions closer than that into one and its union output then DUPLICATES the base lines between them (checked: 1-3 lines apart)
                let mut pos: Vec<usize> = vec![];
                for p in raw {
                    if pos.last().is_none_or(|l| p >= l + 6) {
                        pos.push(p);
                    }
                }
                for (q, p) in pos.iter().enumerate().rev() {
                    for k in (0..1 + r.below(2)).rev() {
                        v.insert(*p, format!("{tag} {case}-{q}-{k}\n"));
                    }
                }
                (v, pos)
            };
            let ((o, po), (t, pt)) = (ins(&mut r, "ours"), ins(&mut r, "theirs"));
            // an ours point and a theirs point 1 or 2 base lines apart: git coalesces them into one region and its union output duplicates the base lines between (see property_union_reference_model_dense)
            if po.iter().any(|p| pt.iter().any(|q| p != q && p.abs_diff(*q) < 6)) {
                skipped += 1;
                continue;
            }
            let (b, ob, tb) = (txt(&base), txt(&o), txt(&t));
            let (gcode, gout) = run_git("--union", &b, &ob, &tb);
            assert!(gcode >= 0 && gcode < 255, "git failed case {case}");
            let (pcode, _) = run_git("--diff3", &b, &ob, &tb);
            if pcode > 0 {
                same_point += 1;
            }
            match merge3_opts(&b, &ob, &tb, true) {
                Merge3::Clean { bytes, .. } => {
                    if bytes == gout {
                        agree_union += 1;
                    } else if bad.len() < 3 {
                        bad.push(format!("case {case}: union bytes differ\nbase {base:?}\nours {o:?}\ntheirs {t:?}\nmine {:?}\ngit  {:?}", String::from_utf8_lossy(&bytes), String::from_utf8_lossy(&gout)));
                    }
                }
                other => {
                    if bad.len() < 3 {
                        bad.push(format!("case {case}: expected clean with union, got {other:?}\nbase {base:?}\nours {o:?}\ntheirs {t:?}"));
                    }
                }
            }
            match merge3(&b, &ob, &tb) {
                Merge3::Conflict(_) if pcode > 0 => plain_agree += 1,
                Merge3::Clean { .. } if pcode == 0 => plain_agree += 1,
                other => {
                    if bad.len() < 3 {
                        bad.push(format!(
                            "case {case}: plain disagrees with git (exit {pcode}): {other:?}"
                        ));
                    }
                }
            }
        }
        let compared = 4000 - skipped;
        let summary = format!(
            "union differential (insert-only sides, 4000 generated, {skipped} skipped as near-adjacent across sides, {compared} compared): git conflicts without union in {same_point}; union output equals git --union in {agree_union}; plain agrees with git in {plain_agree}\n"
        );
        if let Ok(p) = std::env::var("LM_UNION_OUT") {
            std::fs::write(p, &summary).unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            agree_union == compared && plain_agree == compared,
            "{summary}{}",
            bad.join("\n---\n")
        );
    }

    /// Reference model for dense insert-only edits (points may be adjacent): result = for each base position p: ours blocks at p, theirs blocks at p, then base line p.
    #[test]
    fn property_union_reference_model_dense() {
        let mut r = Rng(0x7A5E_C0DE_1357_9BDF);
        for case in 0..3000 {
            let n = 1 + r.below(25);
            let base: Vec<String> = (0..n).map(|k| format!("line {k}\n")).collect();
            let mut blocks = |r: &mut Rng, tag: &str| -> Vec<Vec<String>> {
                let mut b: Vec<Vec<String>> = vec![vec![]; n + 1];
                for q in 0..1 + r.below(4) {
                    let p = r.below(n + 1);
                    if b[p].is_empty() {
                        b[p] = (0..1 + r.below(3)).map(|k| format!("{tag} {case}-{q}-{k}\n")).collect();
                    }
                }
                b
            };
            let (ob, tb) = (blocks(&mut r, "ours"), blocks(&mut r, "theirs"));
            let build = |blk: &Vec<Vec<String>>| -> Vec<String> {
                let mut v = vec![];
                for p in 0..=n {
                    v.extend(blk[p].iter().cloned());
                    if p < n {
                        v.push(base[p].clone());
                    }
                }
                v
            };
            let (o, t) = (build(&ob), build(&tb));
            let mut exp = vec![];
            for p in 0..=n {
                exp.extend(ob[p].iter().cloned());
                exp.extend(tb[p].iter().cloned());
                if p < n {
                    exp.push(base[p].clone());
                }
            }
            match merge3_opts(&txt(&base), &txt(&o), &txt(&t), true) {
                Merge3::Clean { bytes, .. } => {
                    assert_eq!(bytes, txt(&exp), "case {case}\nbase {base:?}\nours {o:?}\ntheirs {t:?}")
                }
                other => panic!("case {case}: {other:?}\nbase {base:?}\nours {o:?}\ntheirs {t:?}"),
            }
        }
    }
}
