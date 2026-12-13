//! BLOOM_ANALYZE=1: measurement-only counters (no behaviour change) for a multi-client git scenario: users `alice`, `bob` and `carol`
//! each work in their own top-level directory (private) and push to one bare repository `shared.git` (shared). Counted: the would-be
//! hit rate of a push-invalidated metadata cache, the private/shared traffic split, and git loose-object write sequences that one Batch
//! could carry. Printed cumulatively at every `.bloom-mark-` lookup as `ANA <label> k=v ...`; a measurement script turns the deltas
//! between two marks into a per-step table.
use crate::poison::Unpoison;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
pub const AREAS: [&str; 3] = ["other", "shared", "private"]; // shared = shared.git (the only directory that other clients change in that scenario)
#[derive(Default)]
pub struct Ana {
    area: HashMap<u64, u8>,
    seen_name: HashMap<(u64, String), (Instant, bool)>,
    seen_attr: HashMap<u64, (Instant, bool)>,
    // [kind 0=lookup 1=getattr][area][bucket: total, lt1, 1-10, gt10, first, invalidated]
    hit: [[[u64; 6]; 3]; 2],
    // [area][type] -> (n, ms)
    rpc: HashMap<(u8, &'static str), (u64, f64)>,
    seqs: HashMap<u64, Seq>,
    seq_done: u64,
    seq_rpcs: u64,
    names: HashMap<(u64, String), u64>,
}
struct Seq {
    last: Instant,
    events: u32,
    area: u8,
}
static A: OnceLock<Option<Mutex<Ana>>> = OnceLock::new();
thread_local! { static CUR_AREA: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }
fn on() -> Option<&'static Mutex<Ana>> {
    A.get_or_init(|| {
        if std::env::var("BLOOM_ANALYZE").is_ok_and(|v| v == "1") {
            Some(Mutex::new(Ana::default()))
        } else {
            None
        }
    })
    .as_ref()
}
pub fn enabled() -> bool {
    on().is_some()
}
fn child_area(g: &Ana, parent: u64, name: &str) -> u8 {
    let pa = g.area.get(&parent).copied().unwrap_or(0);
    if pa == 0 {
        match name {
            "shared.git" => 1,
            "alice" | "bob" | "carol" => 2,
            _ => 0,
        }
    } else {
        pa
    }
}
/// the op about to issue RPCs works on this inode (RPCs are attributed to its area)
pub fn set_area(ino: u64) {
    if let Some(m) = on() {
        let a = m.lock().unpoison().area.get(&ino).copied().unwrap_or(0);
        CUR_AREA.with(|c| c.set(a));
    }
}
pub fn set_area_for_name(parent: u64, name: &str) {
    if let Some(m) = on() {
        let g = m.lock().unpoison();
        let a = child_area(&g, parent, name);
        CUR_AREA.with(|c| c.set(a));
    }
}
pub fn rpc(name: &'static str, ms: f64) {
    if let Some(m) = on() {
        let a = CUR_AREA.with(|c| c.get());
        let mut g = m.lock().unpoison();
        let e = g.rpc.entry((a, name)).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += ms;
    }
}
fn bucket(t: Instant) -> usize {
    let d = t.elapsed();
    if d < Duration::from_secs(1) {
        1
    } else if d < Duration::from_secs(10) {
        2
    } else {
        3
    }
}
fn count(h: &mut [u64; 6], prev: Option<(Instant, bool)>) {
    h[0] += 1;
    match prev {
        None => h[4] += 1,
        Some((_, false)) => h[5] += 1,
        Some((t, true)) => h[bucket(t)] += 1,
    }
}
/// a lookup reached the client (ino = None: ENOENT)
pub fn lookup(parent: u64, name: &str, ino: Option<u64>) {
    let Some(m) = on() else { return };
    let mut g = m.lock().unpoison();
    let a = child_area(&g, parent, name);
    if let Some(i) = ino {
        g.area.insert(i, a);
    }
    let prev = g.seen_name.get(&(parent, name.to_string())).copied();
    count(&mut g.hit[0][a as usize], prev);
    g.seen_name.insert((parent, name.to_string()), (Instant::now(), true));
    if let Some(i) = ino {
        g.seen_attr.insert(i, (Instant::now(), true));
        g.names.insert((parent, name.to_string()), i);
    }
    CUR_AREA.with(|c| c.set(a));
}
pub fn getattr(ino: u64) {
    let Some(m) = on() else { return };
    let mut g = m.lock().unpoison();
    let a = g.area.get(&ino).copied().unwrap_or(0);
    let prev = g.seen_attr.get(&ino).copied();
    count(&mut g.hit[1][a as usize], prev);
    g.seen_attr.insert(ino, (Instant::now(), true));
    CUR_AREA.with(|c| c.set(a));
}
/// our own namespace mutation of (parent,name): kills the cached name and the parent dir's attrs
pub fn mutate_name(parent: u64, name: &str, new_ino: Option<u64>) {
    let Some(m) = on() else { return };
    let mut g = m.lock().unpoison();
    if let Some(e) = g.seen_name.get_mut(&(parent, name.to_string())) {
        e.1 = false;
    }
    if let Some(e) = g.seen_attr.get_mut(&parent) {
        e.1 = false;
    }
    let a = child_area(&g, parent, name);
    if let Some(i) = new_ino {
        g.area.insert(i, a);
        g.seen_attr.insert(i, (Instant::now(), true));
        g.names.insert((parent, name.to_string()), i);
        // C: a create starts a candidate sequence
        g.seqs.insert(
            i,
            Seq {
                last: Instant::now(),
                events: 1,
                area: a,
            },
        );
    } else {
        g.names.remove(&(parent, name.to_string()));
    }
    CUR_AREA.with(|c| c.set(a));
}
pub fn mutate_ino(ino: u64) {
    let Some(m) = on() else { return };
    let mut g = m.lock().unpoison();
    if let Some(e) = g.seen_attr.get_mut(&ino) {
        e.1 = false;
    }
    if let Some(s) = g.seqs.get_mut(&ino) {
        if s.last.elapsed() < Duration::from_millis(50) {
            s.events += 1;
            s.last = Instant::now();
        } else {
            g.seqs.remove(&ino);
        }
    }
}
/// rename of (od,on) -> (nd,nn): ends a sequence if the moved inode was created <50 ms before
pub fn renamed(od: u64, on_: &str, nd: u64, nn: &str) {
    let Some(m) = on() else { return };
    let mut g = m.lock().unpoison();
    let moved = g.names.get(&(od, on_.to_string())).copied();
    for (p, n) in [(od, on_), (nd, nn)] {
        if let Some(e) = g.seen_name.get_mut(&(p, n.to_string())) {
            e.1 = false;
        }
        if let Some(e) = g.seen_attr.get_mut(&p) {
            e.1 = false;
        }
    }
    if let Some(i) = moved {
        if let Some(s) = g.seqs.remove(&i) {
            if s.last.elapsed() < Duration::from_millis(50) && s.events >= 2 {
                g.seq_done += 1;
                g.seq_rpcs += (s.events + 1) as u64;
                let _ = s.area;
            }
        }
        g.names.remove(&(od, on_.to_string()));
        g.names.insert((nd, nn.to_string()), i);
    }
}
pub fn line(label: &str) -> Option<String> {
    let m = on()?;
    let g = m.lock().unpoison();
    let mut s = format!("ANA {label}");
    for (k, kn) in ["lk", "ga"].iter().enumerate() {
        for a in 0..3 {
            let h = g.hit[k][a];
            s += &format!(
                " {kn}.{}={},{},{},{},{},{}",
                &AREAS[a][..1],
                h[0],
                h[1],
                h[2],
                h[3],
                h[4],
                h[5]
            );
        }
    }
    let mut v: Vec<_> = g.rpc.iter().collect();
    v.sort_by_key(|(k, _)| (k.0, k.1));
    for ((a, n), (c, ms)) in v {
        s += &format!(" r.{}.{}={},{:.0}", &AREAS[*a as usize][..1], n, c, ms);
    }
    s += &format!(" seq={},{}", g.seq_done, g.seq_rpcs);
    Some(s)
}
