//! Signed per-volume tokens. The server only VERIFIES: Ed25519 public keys
//! (kid -> key) come from the config, the signing key lives with the token issuer (`bloom-server token mint`, with the key `bloom-server init` writes, or an external issuer).
//!
//! Token = `bloom2.<payload>.<sig>`: payload = base64url(JSON [`Claims`]), sig = base64url(Ed25519 over the ASCII bytes `bloom2.<payload>`).
use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};

pub const PREFIX: &str = "bloom2.";
/// Tolerated clock difference between minter and server.
pub const SKEW_S: i64 = 60;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Claims {
    pub v: u32,
    pub kid: String,
    /// Holder identity (a user, a machine, a tenant): 1..=48 of `[A-Za-z0-9._-]`. Prefixes every client_id the server stores.
    pub sub: String,
    /// Volume ids the token may use AND create; `["*"]` = operator token.
    pub vols: Vec<String>,
    /// `rw` or `ro` (ro = the read RPCs only).
    pub mode: String,
    pub iat: i64,
    pub exp: i64,
    /// Administration right (DeleteVolume, SetQuota on the token's volumes). Only honoured on an `rw` token. Absent = false, so older tokens keep their meaning.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub admin: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    Malformed,
    UnknownKey,
    BadSignature,
    Expired,
    NotYetValid,
}
impl AuthError {
    #[must_use]
    pub fn why(&self) -> &'static str {
        match self {
            Self::Malformed => "malformed token",
            Self::UnknownKey => "unknown key id",
            Self::BadSignature => "bad signature",
            Self::Expired => "token expired",
            Self::NotYetValid => "token not valid yet",
        }
    }
}

/// The identity of an authenticated caller (scoped around the request handler by authlayer).
#[derive(Clone, Debug)]
pub struct Caller {
    pub sub: String,
    pub vols: Vec<String>,
    pub write: bool,
    pub admin: bool,
    pub static_token: bool,
}
impl Caller {
    /// The static token: every volume, read and write, one shared client namespace.
    #[must_use]
    pub fn static_operator() -> Self {
        Self {
            sub: String::new(),
            vols: vec!["*".into()],
            write: true,
            admin: true,
            static_token: true,
        }
    }
    #[must_use]
    pub fn from_claims(c: &Claims) -> Self {
        Self {
            sub: c.sub.clone(),
            vols: c.vols.clone(),
            write: c.mode == "rw",
            admin: c.admin && c.mode == "rw",
            static_token: false,
        }
    }
    #[must_use]
    pub fn allows_volume(&self, vol: &str) -> bool {
        self.vols.iter().any(|v| v == "*" || v == vol)
    }
    /// The writer identity stored by the server: the verified sub in front of the client's own id (static callers keep the shared namespace).
    #[must_use]
    pub fn bind(&self, client_id: &str) -> String {
        if self.sub.is_empty() {
            client_id.to_string()
        } else {
            format!("{}/{client_id}", self.sub)
        }
    }
    /// Inverse of [`Caller::bind`] for ids sent back to the client.
    #[must_use]
    pub fn unbind<'a>(&self, stored: &'a str) -> &'a str {
        if self.sub.is_empty() {
            stored
        } else {
            stored
                .strip_prefix(&self.sub)
                .and_then(|s| s.strip_prefix('/'))
                .unwrap_or(stored)
        }
    }
}

/// kid -> raw 32-byte Ed25519 public key.
#[derive(Clone, Debug, Default)]
pub struct KeySet {
    keys: HashMap<String, Vec<u8>>,
}
impl KeySet {
    /// Lines `kid base64(public key)` (also `kid:base64`), `#` comments and blanks ignored. A bad line rejects the whole file (the previous set stays).
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut keys = HashMap::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (kid, key) = line
                .split_once([' ', ':', '\t'])
                .ok_or_else(|| format!("line {}: expected `kid base64key`", n + 1))?;
            let raw = B64
                .decode(key.trim().trim_end_matches('='))
                .or_else(|_| base64::engine::general_purpose::STANDARD.decode(key.trim()))
                .map_err(|e| format!("line {}: bad base64: {e}", n + 1))?;
            if raw.len() != 32 {
                return Err(format!(
                    "line {}: an Ed25519 public key is 32 bytes, got {}",
                    n + 1,
                    raw.len()
                ));
            }
            if keys.insert(kid.trim().to_string(), raw).is_some() {
                return Err(format!("line {}: duplicate kid", n + 1));
            }
        }
        Ok(Self { keys })
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.keys.len()
    }
}

fn split(token: &str) -> Result<(&str, &str, &str), AuthError> {
    let rest = token.strip_prefix(PREFIX).ok_or(AuthError::Malformed)?;
    let (payload, sig) = rest.split_once('.').ok_or(AuthError::Malformed)?;
    if payload.is_empty() || sig.is_empty() || sig.contains('.') {
        return Err(AuthError::Malformed);
    }
    Ok((&token[..PREFIX.len() + payload.len()], payload, sig))
}

/// Decodes the claims WITHOUT checking anything (for `bloom-server token show`).
pub fn decode_claims(token: &str) -> Result<Claims, AuthError> {
    let (_, payload, _) = split(token)?;
    let raw = B64.decode(payload).map_err(|_| AuthError::Malformed)?;
    serde_json::from_slice(&raw).map_err(|_| AuthError::Malformed)
}

/// Why `verify` refuses these claims whatever the key and the time (as `Malformed`), or None: also checked by `bloom-server
/// token mint` before it signs.
#[must_use]
pub fn claims_problem(c: &Claims) -> Option<&'static str> {
    if c.v != 2 {
        return Some("unknown token version");
    }
    if c.sub.is_empty()
        || c.sub.len() > 48
        || !c
            .sub
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
    {
        return Some("the holder name (--sub) must be 1 to 48 of A-Z a-z 0-9 . _ -");
    }
    if c.vols.is_empty() || c.vols.len() > 64 {
        return Some("a token names 1 to 64 volumes");
    }
    if !matches!(c.mode.as_str(), "rw" | "ro") {
        return Some("the mode must be rw or ro");
    }
    None
}

/// Full verification: structure, key id, signature, validity window, claim sanity.
pub fn verify(token: &str, keys: &KeySet, now_s: i64) -> Result<Claims, AuthError> {
    let (signed, _, sig) = split(token)?;
    let claims = decode_claims(token)?;
    if claims_problem(&claims).is_some() {
        return Err(AuthError::Malformed);
    }
    let key = keys.keys.get(&claims.kid).ok_or(AuthError::UnknownKey)?;
    let sig = B64.decode(sig).map_err(|_| AuthError::Malformed)?;
    UnparsedPublicKey::new(&ED25519, key)
        .verify(signed.as_bytes(), &sig)
        .map_err(|_| AuthError::BadSignature)?;
    if now_s > claims.exp + SKEW_S {
        return Err(AuthError::Expired);
    }
    if now_s + SKEW_S < claims.iat {
        return Err(AuthError::NotYetValid);
    }
    Ok(claims)
}

// ---- minting (`bloom-server init` and `bloom-server token`, offline; the running server never calls these)
/// New key pair: (PKCS#8 private key bytes, 32-byte public key).
pub fn keygen() -> Result<(Vec<u8>, Vec<u8>), String> {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|e| e.to_string())?;
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).map_err(|e| e.to_string())?;
    Ok((pkcs8.as_ref().to_vec(), pair.public_key().as_ref().to_vec()))
}
pub fn mint(pkcs8: &[u8], claims: &Claims) -> Result<String, String> {
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8).map_err(|e| e.to_string())?;
    let payload = B64.encode(serde_json::to_vec(claims).map_err(|e| e.to_string())?);
    let signed = format!("{PREFIX}{payload}");
    let sig = pair.sign(signed.as_bytes());
    Ok(format!("{signed}.{}", B64.encode(sig.as_ref())))
}
#[must_use]
pub fn pub_line(kid: &str, public: &[u8]) -> String {
    format!("{kid} {}", B64.encode(public))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn claims(kid: &str, vols: &[&str], mode: &str, iat: i64, exp: i64) -> Claims {
        Claims {
            v: 2,
            kid: kid.into(),
            sub: "vm-17".into(),
            vols: vols.iter().map(|s| (*s).into()).collect(),
            mode: mode.into(),
            iat,
            exp,
            admin: false,
        }
    }
    fn setup() -> (Vec<u8>, KeySet) {
        let (sk, pk) = keygen().unwrap();
        (sk, KeySet::parse(&pub_line("k1", &pk)).unwrap())
    }

    #[test]
    fn a_minted_token_verifies_and_scopes_volumes() {
        let (sk, keys) = setup();
        let t = mint(&sk, &claims("k1", &["a", "b"], "rw", 1000, 2000)).unwrap();
        let c = verify(&t, &keys, 1500).unwrap();
        let who = Caller::from_claims(&c);
        assert!(who.allows_volume("a") && who.allows_volume("b") && !who.allows_volume("c") && who.write);
        assert_eq!(who.bind("mount1"), "vm-17/mount1");
        assert_eq!(who.unbind("vm-17/mount1"), "mount1");
        assert_eq!(who.unbind("other/x"), "other/x");
        assert!(Caller::static_operator().allows_volume("anything"));
        assert_eq!(Caller::static_operator().bind("m"), "m");
        let ro = Caller::from_claims(
            &verify(
                &mint(&sk, &claims("k1", &["*"], "ro", 1000, 2000)).unwrap(),
                &keys,
                1500,
            )
            .unwrap(),
        );
        assert!(ro.allows_volume("zzz") && !ro.write && !ro.admin);
        assert!(!who.admin && Caller::static_operator().admin);
        let adm = Caller::from_claims(
            &verify(
                &mint(
                    &sk,
                    &Claims {
                        admin: true,
                        ..claims("k1", &["a"], "rw", 1000, 2000)
                    },
                )
                .unwrap(),
                &keys,
                1500,
            )
            .unwrap(),
        );
        assert!(adm.admin && adm.allows_volume("a") && !adm.allows_volume("b"));
        let ro_adm = Caller::from_claims(
            &verify(
                &mint(
                    &sk,
                    &Claims {
                        admin: true,
                        ..claims("k1", &["a"], "ro", 1000, 2000)
                    },
                )
                .unwrap(),
                &keys,
                1500,
            )
            .unwrap(),
        );
        assert!(!ro_adm.admin, "admin needs an rw token");
    }
    #[test]
    fn expiry_validity_window_and_skew() {
        let (sk, keys) = setup();
        let t = mint(&sk, &claims("k1", &["a"], "rw", 1000, 2000)).unwrap();
        assert!(verify(&t, &keys, 2000 + SKEW_S).is_ok(), "within the skew after exp");
        assert_eq!(verify(&t, &keys, 2000 + SKEW_S + 1), Err(AuthError::Expired));
        assert!(verify(&t, &keys, 1000 - SKEW_S).is_ok());
        assert_eq!(verify(&t, &keys, 1000 - SKEW_S - 1), Err(AuthError::NotYetValid));
    }
    #[test]
    fn tampering_is_detected() {
        let (sk, keys) = setup();
        let t = mint(&sk, &claims("k1", &["a"], "ro", 1000, 2000)).unwrap();
        // edit the claims (ro -> rw, volume a -> *) and keep the signature
        let forged_claims = claims("k1", &["*"], "rw", 1000, 2000);
        let payload = B64.encode(serde_json::to_vec(&forged_claims).unwrap());
        let sig = t.rsplit('.').next().unwrap();
        assert_eq!(
            verify(&format!("{PREFIX}{payload}.{sig}"), &keys, 1500),
            Err(AuthError::BadSignature)
        );
        // flip a signature byte
        let mut raw = B64.decode(sig).unwrap();
        raw[0] ^= 1;
        let bad = format!("{}.{}", &t[..t.rfind('.').unwrap()], B64.encode(raw));
        assert_eq!(verify(&bad, &keys, 1500), Err(AuthError::BadSignature));
        // garbage
        for g in [
            "",
            "bloom2.",
            "bloom2.x",
            "bloom2.x.y",
            "bloom2.x.y.z",
            "static-token",
            "bloom1.aa.bb",
        ] {
            assert_eq!(verify(g, &keys, 1500), Err(AuthError::Malformed), "{g}");
        }
    }
    #[test]
    fn unknown_kid_wrong_key_and_rotation() {
        let (sk1, pk1) = keygen().unwrap();
        let (sk2, pk2) = keygen().unwrap();
        let only_old = KeySet::parse(&pub_line("k1", &pk1)).unwrap();
        let both = KeySet::parse(&format!(
            "{}\n# rotation\n{}\n",
            pub_line("k1", &pk1),
            pub_line("k2", &pk2)
        ))
        .unwrap();
        assert_eq!(both.len(), 2);
        let t2 = mint(&sk2, &claims("k2", &["a"], "rw", 1000, 2000)).unwrap();
        assert_eq!(
            verify(&t2, &only_old, 1500),
            Err(AuthError::UnknownKey),
            "new kid not configured yet"
        );
        assert!(verify(&t2, &both, 1500).is_ok());
        let t1 = mint(&sk1, &claims("k1", &["a"], "rw", 1000, 2000)).unwrap();
        assert!(verify(&t1, &both, 1500).is_ok());
        let only_new = KeySet::parse(&pub_line("k2", &pk2)).unwrap();
        assert_eq!(
            verify(&t1, &only_new, 1500),
            Err(AuthError::UnknownKey),
            "old key retired: its tokens die"
        );
        // a token signed by k2's private key but claiming kid k1 is a forgery
        let forged = mint(&sk2, &claims("k1", &["a"], "rw", 1000, 2000)).unwrap();
        assert_eq!(verify(&forged, &both, 1500), Err(AuthError::BadSignature));
    }
    #[test]
    fn claim_sanity_and_key_file_errors() {
        let (sk, keys) = setup();
        for bad in [
            claims("k1", &[], "rw", 1, 2),
            claims("k1", &["a"], "admin", 1, 2),
            Claims {
                sub: String::new(),
                ..claims("k1", &["a"], "rw", 1, 2)
            },
            Claims {
                sub: "a/b".into(),
                ..claims("k1", &["a"], "rw", 1, 2)
            },
            Claims {
                v: 1,
                ..claims("k1", &["a"], "rw", 1, 2)
            },
        ] {
            assert_eq!(verify(&mint(&sk, &bad).unwrap(), &keys, 1), Err(AuthError::Malformed));
        }
        assert!(KeySet::parse("k1").is_err());
        assert!(KeySet::parse("k1 !!!").is_err());
        assert!(KeySet::parse("k1 AAAA").is_err(), "too short");
        let (_, pk) = keygen().unwrap();
        assert!(
            KeySet::parse(&format!("{0}\n{0}", pub_line("k1", &pk))).is_err(),
            "duplicate kid"
        );
        assert!(KeySet::parse("# only a comment\n\n").unwrap().is_empty());
    }
}
