//! The tower layer that authenticates every gRPC request BEFORE its body is decoded and scopes the verified [`Caller`] for the handler (a task-local).
//! A tower layer, not a tonic interceptor: an interceptor cannot scope a task-local around the handler future.
use crate::poison::RwLockExt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use crate::auth::{self, Caller, KeySet};

tokio::task_local! { pub static CALLER: Caller; }

/// The authenticated caller of the current request, if any (None in background tasks and in spawned tasks that were not given a scope).
#[must_use]
pub fn caller() -> Option<Caller> {
    CALLER.try_with(Clone::clone).ok()
}
/// Runs `fut` with `who` as the caller (for tasks the handler spawns).
pub async fn scope<F: std::future::Future>(who: Caller, fut: F) -> F::Output {
    CALLER.scope(who, fut).await
}

static N_STATIC: AtomicU64 = AtomicU64::new(0);
static N_SIGNED: AtomicU64 = AtomicU64::new(0);
static N_DENIED: AtomicU64 = AtomicU64::new(0);
#[must_use]
pub fn counts() -> (u64, u64, u64) {
    (N_STATIC.load(Relaxed), N_SIGNED.load(Relaxed), N_DENIED.load(Relaxed))
}

/// Constant-time comparison of the presented `Authorization` value with the static token (no early exit on the first differing byte).
#[must_use]
pub fn token_ok(header: &str, token: &str) -> bool {
    if token.is_empty() {
        return false;
    } // never authenticate against an empty token
    let Some(given) = header.strip_prefix("Bearer ") else {
        return false;
    };
    let (a, b) = (given.as_bytes(), token.as_bytes());
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= usize::from(a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0));
    }
    diff == 0
}

pub struct AuthState {
    pub keys: RwLock<Arc<KeySet>>,
    pub static_token: Option<String>,
}
impl AuthState {
    /// `Err(reason)` = refuse with UNAUTHENTICATED.
    pub fn authenticate(&self, header: Option<&str>) -> Result<Caller, String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        let r = match header.and_then(|h| h.strip_prefix("Bearer ").map(|t| (h, t))) {
            None => Err("missing or malformed Authorization header".to_string()),
            Some((_, tok)) if tok.starts_with(auth::PREFIX) => {
                let keys = self.keys.read_unpoisoned().clone();
                auth::verify(tok, &keys, now)
                    .map(|c| {
                        N_SIGNED.fetch_add(1, Relaxed);
                        Caller::from_claims(&c)
                    })
                    .map_err(|e| e.why().to_string())
            }
            Some((h, _)) => match &self.static_token {
                Some(st) if token_ok(h, st) => {
                    N_STATIC.fetch_add(1, Relaxed);
                    Ok(Caller::static_operator())
                }
                Some(_) => Err("bad token".to_string()),
                None => Err("static tokens are disabled on this server".to_string()),
            },
        };
        if r.is_err() {
            N_DENIED.fetch_add(1, Relaxed);
        }
        r
    }
}

#[derive(Clone)]
pub struct AuthLayer(pub Arc<AuthState>);
impl<S> tower::Layer<S> for AuthLayer {
    type Service = AuthSvc<S>;
    fn layer(&self, s: S) -> AuthSvc<S> {
        AuthSvc {
            inner: s,
            st: self.0.clone(),
        }
    }
}
#[derive(Clone)]
pub struct AuthSvc<S> {
    inner: S,
    st: Arc<AuthState>,
}

impl<S, B> tower::Service<http::Request<B>> for AuthSvc<S>
where
    S: tower::Service<http::Request<B>, Response = http::Response<tonic::body::Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<Box<dyn std::future::Future<Output = Result<S::Response, S::Error>> + Send>>;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let header = req
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        match self.st.authenticate(header.as_deref()) {
            Ok(who) => {
                let clone = self.inner.clone();
                let mut inner = std::mem::replace(&mut self.inner, clone);
                Box::pin(CALLER.scope(who, async move { inner.call(req).await }))
            }
            Err(why) => Box::pin(async move { Ok(tonic::Status::unauthenticated(why).into_http()) }),
        }
    }
}

/// Volume access check of a request: the volume must be one of the token's, and a write RPC needs a read-write token. Unknown volume -> NOT_FOUND (existence is not leaked).
pub fn check_access(vol: &str, method: &str) -> Result<Caller, tonic::Status> {
    let who = caller().ok_or_else(|| tonic::Status::unauthenticated("no authenticated caller"))?;
    if !who.allows_volume(vol) {
        return Err(tonic::Status::not_found("no such volume"));
    }
    const READS: [&str; 16] = [
        "GetQuota",
        "GcStatus",
        "ChunkStoreInfo",
        "ReadPlan",
        "Lookup",
        "GetAttr",
        "ReadDir",
        "ReadLink",
        "Read",
        "StatFs",
        "ListBranches",
        "Diff",
        "OpenSession",
        "RenewSession",
        "CloseSession",
        "GetLock",
    ];
    if !who.write && !READS.contains(&method) {
        return Err(tonic::Status::permission_denied("read-only token"));
    }
    Ok(who)
}

/// Administration check (DeleteVolume, SetQuota): the token must cover the volume (else NOT_FOUND, existence is not leaked) and carry the admin right.
pub fn check_admin(vol: &str) -> Result<Caller, tonic::Status> {
    let who = caller().ok_or_else(|| tonic::Status::unauthenticated("no authenticated caller"))?;
    if !who.allows_volume(vol) {
        return Err(tonic::Status::not_found("no such volume"));
    }
    if !who.admin {
        return Err(tonic::Status::permission_denied("this call needs an admin token"));
    }
    Ok(who)
}
