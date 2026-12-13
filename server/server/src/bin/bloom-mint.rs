//! Token minter for bloom signed tokens: with the signing key written by `bloom-server init` it issues the user tokens of a deployment (an external issuer can mint the same format). The server only verifies.
//!   bloom-mint keygen --kid k1 --out key.pk8 --pub pub.line      new Ed25519 key pair (private key file mode 0600; the public line goes to BLOOMD_TOKEN_PUBKEYS_FILE)
//!   bloom-mint mint --key key.pk8 --kid k1 --sub alice --volume a,b [--mode rw|ro] [--ttl 24h] [--admin] [--iat-offset-s N]     prints the token (--admin: may delete volumes and set quotas; needs rw)
//!   bloom-mint list TOKEN [--pubkeys pub.line]                    prints the claims; with --pubkeys also verifies and says why it would be refused
#[path = "../auth.rs"]
#[allow(dead_code)] // the server's module: this tool uses only its token part
mod auth;
use std::os::unix::fs::PermissionsExt;

fn arg(a: &[String], name: &str) -> Option<String> {
    a.iter().position(|x| x == name).and_then(|i| a.get(i + 1)).cloned()
}
fn ttl_s(s: &str) -> Result<i64, String> {
    let (n, unit) = s.split_at(s.len().saturating_sub(1));
    let n: i64 = n.parse().map_err(|_| format!("bad ttl {s}"))?;
    Ok(match unit {
        "s" => n,
        "m" => n * 60,
        "h" => n * 3600,
        "d" => n * 86400,
        _ => return Err(format!("ttl needs a unit s|m|h|d: {s}")),
    })
}
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

fn run(a: &[String]) -> Result<(), String> {
    match a.get(1).map(String::as_str) {
        Some("keygen") => {
            let (kid, out) = (arg(a, "--kid").ok_or("missing --kid")?, arg(a, "--out").ok_or("missing --out")?);
            let (sk, pk) = auth::keygen()?;
            std::fs::write(&out, &sk).map_err(|e| e.to_string())?;
            std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
            let line = auth::pub_line(&kid, &pk);
            match arg(a, "--pub") { Some(p) => std::fs::write(p, format!("{line}\n")).map_err(|e| e.to_string())?, None => println!("{line}") }
            Ok(())
        }
        Some("mint") => {
            let sk = std::fs::read(arg(a, "--key").ok_or("missing --key")?).map_err(|e| e.to_string())?;
            let iat = now() + arg(a, "--iat-offset-s").map_or(0, |s| s.parse().unwrap_or(0));
            let ttl = ttl_s(&arg(a, "--ttl").unwrap_or_else(|| "24h".into()))?;
            let claims = auth::Claims { v: 2, kid: arg(a, "--kid").ok_or("missing --kid")?, sub: arg(a, "--sub").ok_or("missing --sub")?,
                vols: arg(a, "--volume").ok_or("missing --volume")?.split(',').map(str::to_string).collect(), mode: arg(a, "--mode").unwrap_or_else(|| "rw".into()), iat, exp: iat + ttl, admin: a.iter().any(|x| x == "--admin") };
            println!("{}", auth::mint(&sk, &claims)?);
            Ok(())
        }
        Some("list") => {
            let token = a.get(2).ok_or("missing TOKEN")?;
            let c = auth::decode_claims(token).map_err(|e| e.why().to_string())?;
            println!("{}", serde_json::to_string_pretty(&c).map_err(|e| format!("cannot print the claims: {e}"))?);
            println!("valid from {} until {} (now {})", c.iat, c.exp, now());
            if let Some(p) = arg(a, "--pubkeys") {
                let keys = auth::KeySet::parse(&std::fs::read_to_string(p).map_err(|e| e.to_string())?)?;
                match auth::verify(token, &keys, now()) { Ok(_) => println!("VERIFIES with the given public keys"), Err(e) => println!("REFUSED: {}", e.why()) }
            }
            Ok(())
        }
        _ => Err("usage:\n  bloom-mint keygen --kid KID --out KEY.pk8 [--pub PUB.line]   new Ed25519 key pair (private key file mode 0600; without --pub the public key line is printed)\n  bloom-mint mint --key KEY.pk8 --kid KID --sub NAME --volume A,B [--mode rw|ro] [--ttl 24h] [--admin] [--iat-offset-s N]\n                                                                 prints a token (--admin: may delete volumes and set quotas; needs rw)\n  bloom-mint list TOKEN [--pubkeys PUB.line]                     prints the claims; with --pubkeys also verifies them and says why they would be refused".into()),
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    if let Err(e) = run(&a) {
        eprintln!("bloom-mint: {e}");
        std::process::exit(2);
    }
}
