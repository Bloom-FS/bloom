{
    // bloom s3probe: an object-store round trip (PrepareUpload, presigned PUT, CommitExtents, ReadPlan, presigned GET) with real presigned URLs. Only URLs handed out by the server are used; nothing here can hold a credential.
    use bloom_fs::direct::{self, Cfg, DErr, Kind, Transport};
    use std::sync::Arc;
    use std::time::Instant;
    // the options were validated in amain (a bad value is a usage error before any connection); with --json stdout carries the JSON object only:
    // progress, the OK line and every failure go to stderr. Failures and mismatches always go to stderr.
    let po = s3probe_args(&a[6..])?;
    let json = po.json;
    let say = |s: String| { if json { eprintln!("{s}") } else { println!("{s}") } };
    let info = match c.chunk_store_info(pb::ChunkStoreInfoReq { ctx: ctx.clone() }).await {
        Ok(r) => r.into_inner(),
        Err(st) if st.code() == tonic::Code::Unimplemented => { eprintln!("s3probe: this server has no object store (no chunk store: Unimplemented); file data goes through the plain Write/Read path"); std::process::exit(11); }
        Err(st) => fail(&st),
    };
    say(format!("chunk store: enabled={} chunk {} extent {}..{} chunks (pref {}) max {} per call, url ttl {} s, scheme {}, read plan max {} B, hash {}", info.enabled, info.chunk_size, info.extent_min_chunks, info.extent_max_chunks, info.extent_pref_chunks, info.max_extents_per_call, info.url_ttl_s, info.scheme, info.read_plan_max_bytes, info.hash_algo));
    if !info.enabled { eprintln!("s3probe: this server has no object store (the chunk store is disabled)"); std::process::exit(11); }
    if info.hash_algo != 1 { eprintln!("s3probe: unknown hash_algo {}", info.hash_algo); std::process::exit(1); }
    let cs = info.chunk_size as u64;
    let n = po.n as usize; let par = po.par as usize;
    let want = po.size.unwrap_or(info.extent_pref_chunks as u64 * cs);
    let chunks = (want / cs).clamp(info.extent_min_chunks as u64, info.extent_max_chunks as u64); let elen = chunks * cs;
    if n == 0 || (n as u64) * elen > 1 << 30 { eprintln!("s3probe: --n x --size must be between 1 extent and 1 GiB"); std::process::exit(64); }
    // leftovers of earlier probes: a probe killed hard (SIGKILL, a crash, a lost machine) leaves its test file in the root. Before anything is written, remove the root's regular files named
    // like a probe file (s3probe-<secs>-<nanos>-<random hex>, or the older s3probe-<secs>) whose name time AND mtime (when the listing carries one) are more than 10 minutes old: a concurrent
    // probe's live file is younger, and the live file of a probe whose clock lags is still protected by its fresh mtime (server clock). Also with --put-only (it creates no file, the cleanup is harmless). Never fails the
    // probe: an error or a timeout is a warning and the probe goes on. Only stderr (stdout stays the JSON object with --json); nothing is printed when there is nothing to remove.
    {
        const PFX: &str = "s3probe-"; const AGE_S: u64 = 600;
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        let old_ns = now.as_nanos() as i64 - AGE_S as i64 * 1_000_000_000;
        let name_secs = |name: &str| -> Option<u64> {
            let p: Vec<&str> = name.strip_prefix(PFX)?.split('-').collect();
            let dig = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            let ok = match p.len() { 1 => dig(p[0]), 3 => dig(p[0]) && dig(p[1]) && !p[2].is_empty() && p[2].bytes().all(|b| b.is_ascii_hexdigit()), _ => false };
            if ok { p[0].parse().ok() } else { None }
        };
        let (mut removed, mut errs): (usize, Vec<String>) = (0, vec![]);
        let sweep = async {
            // listing order is by name: with the cookie "s3probe-" the first page starts at the probe names, and the first other name ends the scan (a big root is not listed)
            let (mut olds, mut cookie): (Vec<String>, String) = (vec![], PFX.to_string());
            'pages: loop {
                let r = match c.read_dir(pb::ReadDirReq { ctx: ctx.clone(), ino: 1, cookie: cookie.clone(), limit: 500, plus: true }).await {
                    Ok(r) => r.into_inner(),
                    Err(st) if st.code() == tonic::Code::Unimplemented => return Ok(()),   // a server without ReadDir (a bare chunk-store endpoint for --put-only): nothing to clean
                    Err(st) => return Err(format!("listing the root: {:?}: {}", st.code(), st.message())),
                };
                for e in &r.entries {
                    if !e.name.starts_with(PFX) { break 'pages; }
                    let reg = e.kind == 8 || e.attr.as_ref().is_some_and(|a| a.mode & 0o170000 == 0o100000);
                    let old_name = name_secs(&e.name).is_some_and(|s| s.saturating_add(AGE_S) < now.as_secs());
                    let old_mtime = e.attr.as_ref().is_none_or(|a| a.mtime_ns < old_ns);
                    if reg && old_name && old_mtime { olds.push(e.name.clone()); }
                }
                match r.entries.last() { Some(l) if !r.eof && l.name > cookie => cookie = l.name.clone(), _ => break }
            }
            for name in olds {
                match c.unlink(pb::NameReq { ctx: ctx.clone(), parent: 1, name: name.clone() }).await {
                    Ok(_) => removed += 1,
                    Err(st) if st.code() == tonic::Code::NotFound || st.metadata().get("x-errno").is_some_and(|v| v.as_bytes() == b"2") => {}   // gone meanwhile (another probe's cleanup)
                    Err(st) => errs.push(format!("{name}: {:?}: {}", st.code(), st.message())),
                }
            }
            Ok::<(), String>(())
        };
        let r = tokio::time::timeout(std::time::Duration::from_secs(30), sweep).await;
        if removed > 0 { eprintln!("bloom: s3probe: removed {removed} leftover test file(s) of earlier probes (older than 10 minutes)"); }
        match r {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("bloom: s3probe: warning: could not clean up the leftover test files of earlier probes ({e}); going on"),
            Err(_) => eprintln!("bloom: s3probe: warning: the cleanup of leftover test files of earlier probes took more than 30 s; going on"),
        }
        if let Some(e) = errs.first() { eprintln!("bloom: s3probe: warning: could not remove {} leftover test file(s) of earlier probes (first: {e}); going on", errs.len()); }
    }
    let t = Arc::new(Transport::new(Cfg::from_env()));
    let gate = direct::MemGate::new(po.mem);
    // pseudo-random, incompressible, distinct extents
    let mut seed = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(1, |d| d.as_nanos() as u64) | 1;
    let mut bufs: Vec<Vec<u8>> = Vec::new();
    for _ in 0..n { let mut v = vec![0u8; elen as usize]; for w in v.chunks_mut(8) { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; let b = seed.to_le_bytes(); let l = w.len(); w.copy_from_slice(&b[..l]); } bufs.push(v); }
    let shas: Vec<[u8; 32]> = bufs.iter().map(|b| direct::sha256(b)).collect();
    let pct_of = |v: &mut Vec<f64>, p: f64| -> f64 { if v.is_empty() { return 0.0; } v.sort_by(|a, b| a.total_cmp(b)); v[((v.len() as f64 - 1.0) * p).round() as usize] };
    let mut lat_put: Vec<f64> = vec![]; let mut lat_get: Vec<f64> = vec![]; let mut lat_rng: Vec<f64> = vec![];
    // a unique name: seconds, nanoseconds and 32 random bits, so that two probes (two machines, two shells) never collide
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let rnd = { use std::io::Read; let mut b = [0u8; 4]; let _ = std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b)); u32::from_le_bytes(b) ^ std::process::id().rotate_left(16) ^ now.subsec_nanos() };
    let fname = format!("s3probe-{}-{:09}-{:08x}", now.as_secs(), now.subsec_nanos(), rnd);
    // --put-only: for servers that only offer ChunkStoreInfo and PrepareUpload (no CommitExtents / ReadPlan): no probe file, no commit; the upload is confirmed by a second PrepareUpload (the server HEADs: exists=true)
    let put_only = po.put_only;
    let ino = if put_only { 0 } else { c.create(pb::CreateReq { ctx: ctx.clone(), parent: 1, name: fname.clone(), mode: 0o644, flags: 2, excl: true }).await?.into_inner().ino };
    // Ctrl-C / SIGTERM while the probe file exists (and no --keep): a watcher thread removes the file, then exits 130 / 143
    static PROBE_SIG: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);
    static PROBE_DONE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    extern "C" fn on_probe_sig(s: libc::c_int) { PROBE_SIG.store(s, std::sync::atomic::Ordering::SeqCst); }
    if !put_only && !po.keep {
        unsafe { let mut sa: libc::sigaction = std::mem::zeroed(); sa.sa_sigaction = on_probe_sig as extern "C" fn(libc::c_int) as usize; libc::sigemptyset(&mut sa.sa_mask); libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut()); libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut()); }
        let (mut c2, ctx2, name2, rt) = (c.clone(), ctx.clone(), fname.clone(), tokio::runtime::Handle::current());
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(50));
            let s = PROBE_SIG.load(std::sync::atomic::Ordering::SeqCst);
            if s == 0 { continue; }
            if !PROBE_DONE.load(std::sync::atomic::Ordering::SeqCst) {
                let r = rt.block_on(async { tokio::time::timeout(std::time::Duration::from_secs(10), c2.unlink(pb::NameReq { ctx: ctx2.clone(), parent: 1, name: name2.clone() })).await });
                if matches!(r, Ok(Ok(_))) { eprintln!("s3probe: interrupted: the probe file {name2} was removed"); } else { eprintln!("s3probe: interrupted: could NOT remove the probe file {name2} from the volume root: remove it by hand"); }
            }
            std::process::exit(128 + s);
        });
    }
    say(format!("probe {fname} ino {ino}: {n} extents of {elen} B ({chunks} chunks), {par} parallel PUTs"));
    let hdrs = |h: &[pb::Header]| -> Vec<(String, String)> { h.iter().map(|x| (x.name.clone(), x.value.clone())).collect() };
    // 1. PrepareUpload + parallel PUT (batches of max_extents_per_call); expired targets are asked for again once
    let t_all = Instant::now();
    let mut rep_put: Option<(String, Vec<(String, String)>)> = None; let mut rep_get: Option<(String, Vec<(String, String)>, u64, u64, Vec<u32>, Option<Vec<u8>>)> = None;
    let mut todo: Vec<usize> = (0..n).collect(); let mut exists = 0usize; let mut renewed = 0usize; let mut put_bytes = 0u64;
    for round in 0..2 {
        if todo.is_empty() { break; }
        let mut targets: Vec<(usize, pb::UploadTarget)> = vec![];
        for part in todo.chunks(info.max_extents_per_call.max(1) as usize) {
            let r = c.prepare_upload(pb::PrepareUploadReq { ctx: ctx.clone(), extents: part.iter().map(|&i| pb::ExtentSpec { sha256: shas[i].to_vec(), len: elen as u32, block: false }).collect() }).await?.into_inner();
            if r.targets.len() != part.len() { eprintln!("s3probe: PrepareUpload answered {} targets for {} extents", r.targets.len(), part.len()); std::process::exit(1); }
            for (k, tg) in r.targets.into_iter().enumerate() { if tg.sha256 != shas[part[k]] { eprintln!("s3probe: PrepareUpload target {k} does not echo the sha256 (order broken)"); std::process::exit(1); } targets.push((part[k], tg)); }
        }
        let mut jobs = vec![]; let mut idx = vec![];
        for (i, tg) in &targets { if tg.exists { exists += 1; continue; }
            if tg.method != "PUT" || tg.url.is_empty() { eprintln!("s3probe: unusable target for extent {i} (method '{}')", tg.method); std::process::exit(1); }
            if rep_put.is_none() { rep_put = Some((tg.url.clone(), hdrs(&tg.headers))); } jobs.push(direct::PutJob { url: tg.url.clone(), headers: hdrs(&tg.headers), data: &bufs[*i] }); idx.push(*i); }
        let t = t.clone(); let gate = &gate;
        let res: Vec<(Result<(), DErr>, f64)> = direct::par_map(jobs, par, |_, j| { gate.acquire(j.data.len() as u64); let t0 = Instant::now(); let r = t.put_hedged(&j.url, &j.headers, j.data); gate.release(j.data.len() as u64); (r, t0.elapsed().as_secs_f64() * 1000.0) });
        todo.clear();
        for (k, (r, ms)) in res.into_iter().enumerate() {
            match r { Ok(()) => { lat_put.push(ms); put_bytes += elen; } Err(e) if e.kind == Kind::Expired && round == 0 => { renewed += 1; todo.push(idx[k]); } Err(e) => { eprintln!("s3probe: PUT of extent {} failed: {e}", idx[k]); std::process::exit(1); } }
        }
    }
    let up_s = t_all.elapsed().as_secs_f64();
    say(format!("PUT: {} uploaded, {} already stored, {} renewed after expiry, {:.2} s wall, {:.1} MiB/s aggregate", lat_put.len(), exists, renewed, up_s, put_bytes as f64 / 1048576.0 / up_s.max(1e-9)));
    if put_only {
        let mut seen = 0usize; let t_v = Instant::now();
        for part in (0..n).collect::<Vec<_>>().chunks(info.max_extents_per_call.max(1) as usize) {
            let r = c.prepare_upload(pb::PrepareUploadReq { ctx: ctx.clone(), extents: part.iter().map(|&i| pb::ExtentSpec { sha256: shas[i].to_vec(), len: elen as u32, block: false }).collect() }).await?.into_inner();
            seen += r.targets.iter().filter(|x| x.exists).count();
        }
        let mean = if lat_put.is_empty() { 0.0 } else { lat_put.iter().sum::<f64>() / lat_put.len() as f64 };
        let (p50, p95, mx) = (pct_of(&mut lat_put, 0.5), pct_of(&mut lat_put, 0.95), pct_of(&mut lat_put, 1.0));
        say(format!("confirm: {seen}/{n} extents report exists=true after upload ({:.0} ms for the HEAD round)", t_v.elapsed().as_secs_f64() * 1000.0));
        say(format!("latency ms  PUT mean {mean:.0} p50 {p50:.0} p95 {p95:.0} max {mx:.0}"));
        say(format!("transport: {}", t.st.line()));
        if json { println!("{{\"extents\":{n},\"extent_bytes\":{elen},\"par\":{par},\"put_mib_s\":{:.2},\"put_wall_s\":{up_s:.3},\"put_ms\":{{\"mean\":{mean:.0},\"p50\":{p50:.0},\"p95\":{p95:.0},\"max\":{mx:.0}}},\"confirmed\":{seen},\"retries\":{}}}", put_bytes as f64 / 1048576.0 / up_s.max(1e-9), t.st.retries.load(std::sync::atomic::Ordering::Relaxed)); }
        if seen != n || lat_put.len() + exists != n { eprintln!("s3probe: FAIL (put-only: {seen}/{n} confirmed)"); std::process::exit(1); }
        say(format!("s3probe: OK put-only ({} B uploaded and confirmed by the server)", put_bytes));
        std::process::exit(0);
    }
    // 2. CommitExtents (publish_size false, then one SetAttr(size) like WriteBlocks); a `missing` answer re-uploads exactly those, once
    let refs: Vec<pb::ExtentRef> = (0..n).map(|i| pb::ExtentRef { sha256: shas[i].to_vec(), len: elen as u32, first_chunk: i as u64 * chunks, chunk_crc32c: bufs[i].chunks(cs as usize).map(direct::crc32c).collect() }).collect();
    let t_c = Instant::now(); let mut committed = 0u32;
    for part in refs.chunks(info.max_extents_per_call.max(1) as usize) {
        let mut req = pb::CommitExtentsReq { ctx: ctx.clone(), ino, extents: part.to_vec(), publish_size: false, new_size: 0 };
        for attempt in 0..2 {
            let r = c.commit_extents(req.clone()).await?.into_inner();
            if r.applied { committed += r.chunks; break; }
            if attempt == 1 || r.missing.is_empty() { eprintln!("s3probe: CommitExtents refused ({} missing)", r.missing.len()); std::process::exit(1); }
            say(format!("commit: {} extent(s) missing in S3, uploading them again", r.missing.len()));
            let pr = c.prepare_upload(pb::PrepareUploadReq { ctx: ctx.clone(), extents: r.missing.iter().map(|m| pb::ExtentSpec { sha256: m.clone(), len: elen as u32, block: false }).collect() }).await?.into_inner();
            for tg in pr.targets { if tg.exists { continue; } let i = shas.iter().position(|s| s[..] == tg.sha256[..]).ok_or("re-upload: the server named an extent this probe did not send")?; t.put(&tg.url, &hdrs(&tg.headers), &bufs[i]).map_err(|e| format!("re-upload: {e}"))?; }
            req = req.clone();
        }
    }
    c.set_attr(pb::SetAttrReq { ctx: ctx.clone(), ino, mask: 8, size: n as u64 * elen, ..Default::default() }).await?;
    say(format!("commit: {committed} pointer rows in {:.0} ms, size published {} B", t_c.elapsed().as_secs_f64() * 1000.0, n as u64 * elen));
    // 3. ReadPlan -> presigned GETs (whole objects: sha256 + crc32c; plus one ranged chunk per extent: crc32c), compared byte for byte with what we wrote
    let mut mism = 0usize; let mut checked = 0u64; let mut inline_b = 0u64; let mut remote_n = 0usize; let mut got_bytes = 0u64;
    if !po.no_get {
        let total = n as u64 * elen; let mut off = 0u64; let mut gjobs = vec![]; let mut meta = vec![];
        let t_g = Instant::now();
        while off < total {
            let r = c.read_plan(pb::ReadPlanReq { ctx: ctx.clone(), ino, offset: off, len: (total - off).min(info.read_plan_max_bytes) }).await?.into_inner();
            for sg in r.segments {
                match sg.kind {
                    Some(pb::segment::Kind::InlineData(d)) => { inline_b += d.len() as u64; if d[..] != whole(&bufs, elen, sg.offset, d.len() as u64)[..] { mism += 1; eprintln!("MISMATCH inline segment at {}", sg.offset); } }
                    Some(pb::segment::Kind::Remote(rm)) => {
                        remote_n += 1; let full = rm.obj_off == 0 && sg.len == rm.obj_len;
                        gjobs.push(direct::GetJob { url: rm.url.clone(), headers: hdrs(&rm.headers), off: rm.obj_off as u64, len: if full { 0 } else { sg.len as u64 }, chunk: cs as usize, crcs: rm.chunk_crc32c.clone(), sha: if full { Some(rm.sha256.clone()) } else { None } });
                        meta.push((sg.offset, sg.len, rm.obj_len, full, rm.url.clone(), hdrs(&rm.headers), rm.chunk_crc32c.clone()));
                    }
                    None => { if whole(&bufs, elen, sg.offset, sg.len as u64).iter().any(|b| *b != 0) { mism += 1; eprintln!("MISMATCH hole at {} (data was written)", sg.offset); } }
                }
            }
            if r.next_offset <= off && !r.eof { eprintln!("s3probe: ReadPlan made no progress at {off}"); std::process::exit(1); }
            off = if r.eof { total } else { r.next_offset };
        }
        if rep_get.is_none() { if let Some((so, sl, _ol, full, u, h, c)) = meta.first() { let _ = so; rep_get = Some((u.clone(), h.clone(), 0, if *full { 0 } else { *sl as u64 }, c.clone(), None)); } }
        let t2 = t.clone(); let g2 = &gate;
        let res: Vec<(Result<Vec<u8>, DErr>, f64)> = direct::par_map(gjobs, par, |_, j| { g2.acquire(j.len.max(1)); let t0 = Instant::now(); let r = t2.get_verified(&j.url, &j.headers, j.off, j.len, j.chunk, &j.crcs, j.sha.as_deref()); g2.release(j.len.max(1)); (r, t0.elapsed().as_secs_f64() * 1000.0) });
        for (k, (r, ms)) in res.into_iter().enumerate() {
            let (so, sl, _ol, _full, _u, _h, _c) = &meta[k];
            match r { Ok(b) => { lat_get.push(ms); got_bytes += b.len() as u64; checked += b.len() as u64; if b[..] != whole(&bufs, elen, *so, *sl as u64)[..] { mism += 1; eprintln!("MISMATCH remote segment at {so}"); } } Err(e) => { mism += 1; eprintln!("GET of segment at {so} failed: {e}"); } }
        }
        let g_s = t_g.elapsed().as_secs_f64();
        say(format!("GET: {remote_n} remote segment(s) {:.1} MiB + {} B inline, {:.2} s wall (incl. ReadPlan), {:.1} MiB/s, verified sha256+crc32c, mismatches {mism}", got_bytes as f64 / 1048576.0, inline_b, g_s, got_bytes as f64 / 1048576.0 / g_s.max(1e-9)));
        // ranged chunk reads (what a random read costs)
        for (so, sl, _ol, _full, _u, _h, _c) in meta.iter().take(n.min(8)) {
            let r = c.read_plan(pb::ReadPlanReq { ctx: ctx.clone(), ino, offset: *so + cs, len: cs }).await?.into_inner();
            for sg in r.segments { if let Some(pb::segment::Kind::Remote(rm)) = sg.kind {
                let t0 = Instant::now(); let want_len = (sg.len as u64).min(cs);
                match t.get_verified(&rm.url, &hdrs(&rm.headers), rm.obj_off as u64, want_len, cs as usize, &rm.chunk_crc32c.iter().take(1).copied().collect::<Vec<_>>(), None) {
                    Ok(b) => { lat_rng.push(t0.elapsed().as_secs_f64() * 1000.0); if b[..] != whole(&bufs, elen, sg.offset, want_len)[..] { mism += 1; eprintln!("MISMATCH ranged chunk at {}", sg.offset); } }
                    Err(e) => { mism += 1; eprintln!("ranged GET failed: {e}"); }
                } let _ = sl; } }
        }
    }
    // --reps N: N sequential PUTs (same URL, same bytes: re-PUT of a content-addressed object) and N sequential whole-object GETs of extent 0: the latency distribution of
    // the S3 leg as the caller sees it (hedging per BLOOM_CHUNKS_HEDGE_MS / BLOOM_DIRECT_HEDGE_MS; 0 = off). No new objects are created (storage does not grow).
    let reps = po.reps as usize;
    if reps > 0 && !put_only {
        let (mut lp, mut lg): (Vec<f64>, Vec<f64>) = (vec![], vec![]); let mut errs = 0usize;
        // --ab MS: ALTERNATE every rep between a transport with hedging off and one with hedge MS (second copy on a new connection): the minute-to-minute drift of the object store cancels out
        let ab = po.ab;
        if ab > 0 {
            let on = Arc::new(Transport::new(Cfg { hedge: std::time::Duration::from_millis(ab), ..Cfg::from_env() })); let off = Arc::new(Transport::new(Cfg { hedge: std::time::Duration::ZERO, ..Cfg::from_env() }));
            let (mut a_on, mut a_off): (Vec<f64>, Vec<f64>) = (vec![], vec![]);
            if let Some((u, h)) = &rep_put { for i in 0..reps { let (tt, v) = if i % 2 == 0 { (&on, &mut a_on) } else { (&off, &mut a_off) }; let t0 = Instant::now(); match tt.put_hedged(u, h, &bufs[0]) { Ok(()) => v.push(t0.elapsed().as_secs_f64() * 1000.0), Err(e) => { errs += 1; eprintln!("ab PUT failed: {e}"); } } } }
            let f = |v: &mut Vec<f64>| format!("n={} p50 {:.0} p90 {:.0} p95 {:.0} p99 {:.0} max {:.0}", v.len(), pct_of(v, 0.5), pct_of(v, 0.9), pct_of(v, 0.95), pct_of(v, 0.99), pct_of(v, 1.0));
            say(format!("AB {} B alternating PUTs: hedge off {} | hedge {} ms {} | hedges {} wins {} | errors {errs}", elen, f(&mut a_off), ab, f(&mut a_on), on.st.hedges.load(std::sync::atomic::Ordering::Relaxed), on.st.hedge_wins.load(std::sync::atomic::Ordering::Relaxed)));
        } else if let Some((u, h)) = &rep_put { for _ in 0..reps { let t0 = Instant::now(); match t.put_hedged(u, h, &bufs[0]) { Ok(()) => lp.push(t0.elapsed().as_secs_f64() * 1000.0), Err(e) => { errs += 1; eprintln!("rep PUT failed: {e}"); } } } }
        if let Some((u, h, off, len, crcs, _)) = &rep_get { for _ in 0..reps { let t0 = Instant::now(); match t.get_verified(u, h, *off, *len, cs as usize, crcs, None) { Ok(_) => lg.push(t0.elapsed().as_secs_f64() * 1000.0), Err(e) => { errs += 1; eprintln!("rep GET failed: {e}"); } } } }
        let f = |v: &mut Vec<f64>| format!("n={} p50 {:.0} p95 {:.0} p99 {:.0} p99.9 {:.0} max {:.0}", v.len(), pct_of(v, 0.5), pct_of(v, 0.95), pct_of(v, 0.99), pct_of(v, 0.999), pct_of(v, 1.0));
        say(format!("REPS {} B hedge={} ms: PUT {} | GET {} | errors {errs} | hedges {} wins {} timeouts {}", elen, t.cfg.hedge.as_millis(), f(&mut lp), f(&mut lg), t.st.hedges.load(std::sync::atomic::Ordering::Relaxed), t.st.hedge_wins.load(std::sync::atomic::Ordering::Relaxed), t.st.timeouts.load(std::sync::atomic::Ordering::Relaxed)));
    }
    if !po.keep { PROBE_DONE.store(true, std::sync::atomic::Ordering::SeqCst); let _ = c.unlink(pb::NameReq { ctx: ctx.clone(), parent: 1, name: fname.clone() }).await; }
    let pct = |v: &mut Vec<f64>, p: f64| -> f64 { if v.is_empty() { return 0.0; } v.sort_by(|a, b| a.total_cmp(b)); v[((v.len() as f64 - 1.0) * p).round() as usize] };
    let (p50, p95, mx) = (pct(&mut lat_put, 0.5), pct(&mut lat_put, 0.95), pct(&mut lat_put, 1.0));
    let (g50, g95, gmx) = (pct(&mut lat_get, 0.5), pct(&mut lat_get, 0.95), pct(&mut lat_get, 1.0));
    let (r50, r95, rmx) = (pct(&mut lat_rng, 0.5), pct(&mut lat_rng, 0.95), pct(&mut lat_rng, 1.0));
    say(format!("latency ms  PUT p50 {p50:.0} p95 {p95:.0} max {mx:.0} | GET(extent) p50 {g50:.0} p95 {g95:.0} max {gmx:.0} | GET(1 chunk, ranged) p50 {r50:.0} p95 {r95:.0} max {rmx:.0}"));
    say(format!("transport: {}", t.st.line()));
    if json { println!("{{\"extents\":{n},\"extent_bytes\":{elen},\"par\":{par},\"put_mib_s\":{:.2},\"put_ms\":{{\"p50\":{p50:.0},\"p95\":{p95:.0},\"max\":{mx:.0}}},\"get_ms\":{{\"p50\":{g50:.0},\"p95\":{g95:.0},\"max\":{gmx:.0}}},\"get_chunk_ms\":{{\"p50\":{r50:.0},\"p95\":{r95:.0},\"max\":{rmx:.0}}},\"retries\":{},\"hedges\":{},\"mismatches\":{mism},\"verified_bytes\":{checked}}}", put_bytes as f64 / 1048576.0 / up_s.max(1e-9), t.st.retries.load(std::sync::atomic::Ordering::Relaxed), t.st.hedges.load(std::sync::atomic::Ordering::Relaxed)); }
    if mism > 0 { eprintln!("s3probe: FAIL ({mism} mismatch/error)"); std::process::exit(1); }
    say(format!("s3probe: OK ({checked} B verified)"));
}
