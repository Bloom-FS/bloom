//! Wall-clock phase trace for flame graphs of the client (default OFF; `BLOOM_PHASE_TRACE=1` switches it on, then `bloom mount` prints folded stacks to
//! stderr at exit). Cost when off: one relaxed atomic load per `span()` call. Each span measures wall-clock time between its creation and its drop on ONE thread;
//! stacks are per thread (a worker thread of the stream pipeline or of the read prefetch is its own root), the weight of a line is SELF time in microseconds
//! (inclusive time minus the time of the child spans), so the usual folded-stack tools (inferno, flamegraph.pl) sum them correctly. Weights are thread-time: with
//! several threads running at once their sum is larger than the elapsed time of the run.
use crate::poison::Unpoison;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

static ON: AtomicBool = AtomicBool::new(false);
static ACC: Mutex<Option<HashMap<String, (u64, u64)>>> = Mutex::new(None); // stack -> (self microseconds, count)
thread_local! { static STACK: RefCell<Vec<(&'static str, u64)>> = const { RefCell::new(Vec::new()) }; } // (name, microseconds spent in finished children)

pub fn init() {
    if std::env::var_os("BLOOM_PHASE_TRACE").is_some() {
        ON.store(true, Ordering::Relaxed);
    }
}
#[inline]
pub fn on() -> bool {
    ON.load(Ordering::Relaxed)
}

pub struct Guard {
    t0: Instant,
}
/// open a span; keep the returned value alive for the phase (`let _p = phasetrace::span("flush_ino");`)
#[inline]
pub fn span(name: &'static str) -> Option<Guard> {
    if !on() {
        return None;
    }
    STACK.with(|s| s.borrow_mut().push((name, 0)));
    Some(Guard { t0: Instant::now() })
}
impl Drop for Guard {
    fn drop(&mut self) {
        let us = self.t0.elapsed().as_micros() as u64;
        STACK.with(|s| {
            let mut st = s.borrow_mut();
            let key = st.iter().map(|x| x.0).collect::<Vec<_>>().join(";");
            let (_, child) = st.pop().unwrap_or(("", 0));
            if let Some(p) = st.last_mut() {
                p.1 += us;
            }
            let selfus = us.saturating_sub(child);
            let mut g = ACC.lock().unpoison();
            let e = g.get_or_insert_with(HashMap::new).entry(key).or_insert((0, 0));
            e.0 += selfus;
            e.1 += 1;
        });
    }
}
/// the folded stacks: "a;b;c <self microseconds>" per line, plus the call count after a '#'
pub fn folded() -> Vec<String> {
    let g = ACC.lock().unpoison();
    let mut v: Vec<(&String, &(u64, u64))> = g.as_ref().map(|m| m.iter().collect()).unwrap_or_default();
    v.sort_by_key(|a| std::cmp::Reverse(a.1.0));
    v.into_iter().map(|(k, (us, n))| format!("{k} {us} #{n}")).collect()
}
/// printed at the end of a mount: lines starting with "PHASE " on stderr
pub fn dump_stderr() {
    if on() {
        for l in folded() {
            eprintln!("PHASE {l}");
        }
    }
}

/// forget everything measured so far (SIGUSR1 of the mount: the start of the measured window)
pub fn reset() {
    *ACC.lock().unpoison() = None;
}
/// the window since the last reset (SIGUSR2 of the mount): lines starting with "PHASEW "
pub fn dump_window_stderr() {
    if on() {
        for l in folded() {
            eprintln!("PHASEW {l}");
        }
    }
}
