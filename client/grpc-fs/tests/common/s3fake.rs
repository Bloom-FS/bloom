//! In-process S3-like fake (PUT / GET with Range / keep-alive, fault injection) shared by tests/direct.rs and tests/batch.rs
#![allow(dead_code)]
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
pub struct Faults {
    /// answer the next N requests with this status (e.g. 503)
    pub fail_status: Mutex<Vec<u16>>,
    /// cut the connection after this many body bytes on the next GET (once)
    pub cut_after: Mutex<Option<usize>>,
    /// flip one bit in the body of every GET while set
    pub corrupt: Mutex<bool>,
    /// ignore Range (answer 200 with the whole object)
    pub no_range: Mutex<bool>,
    /// 403 Expired on the next N requests
    pub expired: AtomicUsize,
    /// sleep before answering (ms), applied to the next N requests
    pub slow_ms: AtomicU64,
    pub slow_n: AtomicUsize,
    /// close the connection right after answering (Connection: close)
    pub close_after: Mutex<bool>,
    /// use chunked transfer encoding for GET answers
    pub chunked: Mutex<bool>,
}
pub struct Fake {
    pub addr: String,
    pub store: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    pub f: Arc<Faults>,
    pub reqs: Arc<AtomicUsize>,
    pub conns: Arc<AtomicUsize>,
    pub log: Arc<Mutex<Vec<String>>>,
}

pub fn read_req(s: &mut TcpStream) -> Option<(String, String, Vec<(String, String)>, Vec<u8>)> {
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    loop {
        if s.read(&mut b).ok()? == 0 {
            return None;
        }
        head.push(b[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let txt = String::from_utf8_lossy(&head).to_string();
    let mut l = txt.split("\r\n");
    let mut p = l.next()?.split(' ');
    let m = p.next()?.to_string();
    let path = p.next()?.to_string();
    let h: Vec<(String, String)> = l
        .filter_map(|x| {
            x.split_once(':')
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        })
        .collect();
    let cl = h
        .iter()
        .find(|x| x.0 == "content-length")
        .and_then(|x| x.1.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; cl];
    s.read_exact(&mut body).ok()?;
    Some((m, path, h, body))
}
pub fn reply(s: &mut TcpStream, status: u16, extra: &str, body: &[u8], close: bool) {
    let _ = write!(
        s,
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{extra}{}\r\n",
        body.len(),
        if close { "Connection: close\r\n" } else { "" }
    );
    let _ = s.write_all(body);
}

pub fn fake() -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", l.local_addr().unwrap());
    let f = Fake {
        addr,
        store: Default::default(),
        f: Default::default(),
        reqs: Default::default(),
        conns: Default::default(),
        log: Default::default(),
    };
    let (st, fl, rq, cn, lg) = (
        f.store.clone(),
        f.f.clone(),
        f.reqs.clone(),
        f.conns.clone(),
        f.log.clone(),
    );
    std::thread::spawn(move || {
        for c in l.incoming() {
            let mut c = match c {
                Ok(c) => c,
                Err(_) => break,
            };
            cn.fetch_add(1, SeqCst);
            let (st, fl, rq, lg) = (st.clone(), fl.clone(), rq.clone(), lg.clone());
            std::thread::spawn(move || {
                while let Some((m, path, h, body)) = read_req(&mut c) {
                    rq.fetch_add(1, SeqCst);
                    lg.lock().unwrap().push(format!("{m} {path}"));
                    if fl.slow_n.load(SeqCst) > 0 {
                        fl.slow_n.fetch_sub(1, SeqCst);
                        std::thread::sleep(Duration::from_millis(fl.slow_ms.load(SeqCst)));
                    }
                    if fl.expired.load(SeqCst) > 0 {
                        fl.expired.fetch_sub(1, SeqCst);
                        reply(
                            &mut c,
                            403,
                            "",
                            b"<Error><Code>AccessDenied</Code><Message>Request has expired</Message></Error>",
                            false,
                        );
                        continue;
                    }
                    {
                        let mut f = fl.fail_status.lock().unwrap();
                        if !f.is_empty() {
                            let s = f.remove(0);
                            drop(f);
                            reply(&mut c, s, "", b"slow down", false);
                            continue;
                        }
                    }
                    let key = path.split('?').next().unwrap().to_string();
                    let close = *fl.close_after.lock().unwrap();
                    match m.as_str() {
                        "PUT" => {
                            if path.contains("deny") {
                                reply(
                                    &mut c,
                                    403,
                                    "",
                                    b"<Error><Code>SignatureDoesNotMatch</Code></Error>",
                                    false,
                                );
                                continue;
                            }
                            st.lock().unwrap().insert(key, body);
                            reply(&mut c, 200, "ETag: \"x\"\r\n", b"", close);
                        }
                        "GET" => {
                            let obj = match st.lock().unwrap().get(&key) {
                                Some(o) => o.clone(),
                                None => {
                                    reply(&mut c, 404, "", b"<Error><Code>NoSuchKey</Code></Error>", false);
                                    continue;
                                }
                            };
                            let rng = h.iter().find(|x| x.0 == "range").map(|x| x.1.clone());
                            let (status, mut data, extra) = match (&rng, *fl.no_range.lock().unwrap()) {
                                (Some(r), false) => {
                                    let r = r.strip_prefix("bytes=").unwrap();
                                    let (a, b) = r.split_once('-').unwrap();
                                    let a: usize = a.parse().unwrap();
                                    let b: usize = if b.is_empty() {
                                        obj.len() - 1
                                    } else {
                                        b.parse().unwrap()
                                    };
                                    (
                                        206,
                                        obj[a..=b.min(obj.len() - 1)].to_vec(),
                                        format!("Content-Range: bytes {a}-{b}/{}\r\n", obj.len()),
                                    )
                                }
                                _ => (200, obj.clone(), String::new()),
                            };
                            if *fl.corrupt.lock().unwrap() && !data.is_empty() {
                                let i = data.len() / 2;
                                data[i] ^= 1;
                            }
                            if let Some(n) = fl.cut_after.lock().unwrap().take() {
                                let _ = write!(
                                    c,
                                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{extra}\r\n",
                                    data.len()
                                );
                                let _ = c.write_all(&data[..n.min(data.len())]);
                                break;
                            }
                            if *fl.chunked.lock().unwrap() {
                                let _ = write!(c, "HTTP/1.1 {status} X\r\nTransfer-Encoding: chunked\r\n{extra}\r\n");
                                for p in data.chunks(7000) {
                                    let _ = write!(c, "{:x}\r\n", p.len());
                                    let _ = c.write_all(p);
                                    let _ = c.write_all(b"\r\n");
                                }
                                let _ = c.write_all(b"0\r\n\r\n");
                            } else {
                                reply(&mut c, status, &extra, &data, close);
                            }
                        }
                        _ => reply(&mut c, 405, "", b"", false),
                    }
                    if close {
                        break;
                    }
                }
            });
        }
    });
    f
}
