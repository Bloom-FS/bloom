//! The bloom CLI: every user-facing command, all over gRPC. `bloom VOLUME COMMAND [ARGS]` (server from the environment or the config file),
//! `bloom URL CA TOKEN-FILE VOLUME COMMAND [ARGS]` (long form), `bloom volumes`, `bloom config`, `bloom umount DIR`, `bloom flush DIR`.
//! Every command, its synopsis, its help and its exit codes are in CMDS below (`bloom help`, `bloom help COMMAND`, `bloom COMMAND --help`); docs/CLI.md is the reference.
use bloom_fs::pb::{self, bloom_fs_client::BloomFsClient};
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
/// One command of the help: the overview shows `summary` under `group`; `bloom help NAME` shows `synopsis` and `details`.
struct Cmd {
    name: &'static str,
    group: &'static str,
    synopsis: &'static str,
    summary: &'static str,
    details: &'static str,
}
const GROUPS: [&str; 5] = [
    "Mounting",
    "Branches and commits",
    "Tags",
    "Volumes and quota",
    "Configuration and diagnostics",
];
const CMDS: &[Cmd] = &[
    Cmd { name: "mount", group: "Mounting", summary: "mount a branch, tag or commit of the volume on a directory",
        synopsis: "bloom VOLUME mount DIR [--branch REF] [--opt LIST] [--work] [--coherent 1|2|3] [--workers N] [--allow-other] [--foreground]",
        details: "Serves the volume as an ordinary directory through FUSE (Linux). The mount runs in the background;
it is ready when the command returns. Every writable mount of a volume that does not exist yet (also with
--work or --opt) creates it; a tag or a commit only opens an existing volume. Without --opt, when the
server has an object store, file contents go to the object store (attr,setattr,write,neg,batch,blocks).
Written files are sent in the background: run 'bloom flush DIR' or 'bloom umount DIR' before a commit,
tag or merge that must include them. A background mount also writes its messages to a log next to its
control socket: $XDG_RUNTIME_DIR/bloom-<uid>-<hash>.log (or /tmp), mode 0600.

Arguments:
  DIR                an existing directory, the mount point
Options:
  --branch REF       a branch (default: main), a tag or a commit c<N>; a tag or a commit is mounted read-only
  --opt LIST         client options, comma-separated: attr, setattr, write, neg, batch, blocks, locks, xattr
                     (the same as BLOOM_OPT; see docs/CLIENT.md)
  --work             profile for a private volume used by one writer: long kernel caches
  --coherent 1|2|3   less caching, more coherence between several mounts of one volume
  --workers N        FUSE worker threads (default 4)
  --allow-other      let other local users use the mount (needs user_allow_other in /etc/fuse.conf, or root)
  --foreground, -f   stay in the foreground, messages on stderr, until the directory is unmounted
Exit codes: 0 mounted (--foreground: ended cleanly), 1 error (DIR is not a directory, no server,
  FUSE not available), 5 unknown REF or no such volume (a tag, a commit or a branch other than main
  of a volume that does not exist, or a token that may not create it), 64 unknown option,
  75 (--foreground) the mount ended with data it could not store
Example:
  bloom demo mount ~/work --branch experiment" },
    Cmd { name: "umount", group: "Mounting", summary: "store what a mount still buffers, then unmount it",
        synopsis: "bloom umount DIR [--lazy]",
        details: "First asks the mount on DIR to send everything it still buffers to the server, then unmounts it
(fusermount3 -u, fusermount -u, or umount as root) and waits until the mount process has ended (at
most BLOOM_UMOUNT_WAIT_S seconds, default 60). When it returns, the data is on the server: a commit or
a merge right after includes it. Needs no server settings.

Options:
  --lazy             detach the directory even while it is busy
Exit codes: 0 unmounted, 1 the unmount failed, 64 no DIR, an extra argument or an unknown option,
  75 unmounted, but NOT everything could be stored (the refusal lines from the mount's log, with file
  paths, are quoted)
Example:
  bloom umount ~/work" },
    Cmd { name: "flush", group: "Mounting", summary: "store what a mount still buffers, without unmounting",
        synopsis: "bloom flush DIR",
        details: "Asks the mount on DIR to send everything it still buffers to the server: file data not yet
uploaded, the write buffer, queued operations. Use it before commit, tag or merge while the mount stays
up. Only the user who mounted DIR can flush it. Needs no server settings.

Exit codes: 0 everything is stored, 1 no bloom mount answers on DIR, 64 no DIR, an extra argument or
  an option, 75 NOT everything could be stored (the refusal lines from the mount's log, with file
  paths, are quoted)
Example:
  bloom flush ~/work && bloom demo commit main \"nightly\"" },
    Cmd { name: "list", group: "Branches and commits", summary: "list the branches of the volume",
        synopsis: "bloom VOLUME list",
        details: "One line per branch: its name, the last commit under its current state (- before the first one)
and its state (open, or the operation running on it).

Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments (list takes none)
Example:
  bloom demo list" },
    Cmd { name: "branch", group: "Branches and commits", summary: "create a branch from a branch, tag or commit",
        synopsis: "bloom VOLUME branch FROM NAME",
        details: "Creates branch NAME with the content of FROM, in constant time whatever the size of the tree.

Arguments:
  FROM               an existing branch, a tag or a commit c<N>
  NAME               the new branch: 1-64 letters, digits, '.', '_' or '-', not starting with a dot,
                     not of the form c<N>
Exit codes: 0 created, 1 error (NAME exists, FROM unknown, invalid name), 5 no such volume (a token
  that may not create it), 64 bad arguments
Example:
  bloom demo branch main experiment" },
    Cmd { name: "commit", group: "Branches and commits", summary: "freeze the current state of a branch as commit c<N>",
        synopsis: "bloom VOLUME commit BRANCH MESSAGE",
        details: "Freezes the current state of BRANCH as an immutable commit and prints its name (c<N>); the
branch goes on from there. A commit name works wherever a REF is accepted (branch, diff, tag,
resolve, mount --branch). What a mount still buffers is not included: flush or unmount first.

Arguments:
  BRANCH             the branch to commit
  MESSAGE            a free text (quote it)
Exit codes: 0 committed, 1 error, 3 too large (commit in smaller steps), 5 no such volume (a token
  that may not create it), 64 bad arguments (quote the MESSAGE: it is one argument)
Example:
  bloom demo commit main \"release 1\"" },
    Cmd { name: "diff", group: "Branches and commits", summary: "list the paths that differ between two branches, tags or commits",
        synopsis: "bloom VOLUME diff A B [LIMIT [CURSOR]]",
        details: "One line per changed path, from A to B: 'A' added, 'M' modified, 'D' deleted, 'R' renamed
(old -> new), 'X' only extended attributes changed; then the number of changes. When the list is cut
at LIMIT lines, the last line is the command that shows the next page.

Arguments:
  A, B               branches, tags or commits c<N>
  LIMIT              at most this many lines, a number (default: the server's limit)
  CURSOR             where to go on, as printed by the previous page
Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments (LIMIT not a number, more than four
  arguments)
Example:
  bloom demo diff main experiment" },
    Cmd { name: "merge", group: "Branches and commits", summary: "merge one branch into another (three-way, all or nothing)",
        synopsis: "bloom VOLUME merge SOURCE TARGET [--lines[=union]]",
        details: "Applies to TARGET every change made on SOURCE since their common base. All or nothing: when a
path was changed on both sides in a way that cannot be combined, nothing is applied and the conflicts are listed (path: reason) on
stdout. Both must be branches (to merge a tag or a commit, create a branch from it). A merge refused
because another merge runs on the same branches is retried (BLOOM_MERGE_RETRIES attempts, default 20;
the old name BLOOMD_MERGE_RETRIES is still read).

Arguments:
  SOURCE             the branch whose changes are taken
  TARGET             the branch that receives them
Options:
  --lines            a file whose content changed on both sides is merged line by line, like git
                     merge-file (base = the fork point, ours = TARGET, theirs = SOURCE): edits that do
                     not overlap or touch are combined, the same edit is taken once, different edits
                     of the same or adjacent lines conflict ('both modified lines: base A-B / ours C-D /
                     theirs E-F'). No conflict markers are written: one conflict and nothing is merged.
                     Only text: each version at most 1 MiB, UTF-8, no NUL byte, one line-ending style,
                     at most 2048 changed lines per side. A file replaced on one or both sides (sed -i,
                     an editor's save-and-rename) is merged the same way. It does not help with
                     'both created', a deletion ('delete vs modify'), attribute conflicts, hard links,
                     symlinks, special files, directories or type changes.
  --lines=union      as --lines; when both sides only inserted lines at the same place ('base N(none)'),
                     keep both: TARGET's lines first, then SOURCE's (changelogs, lists; review them)
A line merge is textual: build and run the tests afterwards. Details: docs/CLI.md, \"Merging text
files line by line\".
Exit codes: 0 merged or already up to date, 1 error (also: still busy after the retries),
  2 conflicts: nothing was applied, 3 too large (merge in smaller steps), 5 no such volume,
  64 bad arguments (also: BLOOM_MERGE_RETRIES is not a number)
Example:
  bloom demo merge experiment main --lines" },
    Cmd { name: "delete-branch", group: "Branches and commits", summary: "delete a branch (it can be brought back for a while)",
        synopsis: "bloom VOLUME delete-branch NAME [--force]",
        details: "Hides the branch at once; it can be brought back with undelete-branch until its grace window ends,
then the server frees its data. The name stays taken until then. A protected branch (main, and any
branch the server protects) cannot be deleted, --force or not. A branch being merged into or from is
busy: try again when the merge is done. Needs a server with branch deletion on (BLOOMD_BRANCH_GC=1).

Options:
  --force            delete even though the branch holds work that no other branch or commit contains
Exit codes: 0 deleted, 1 error (also: branch deletion is off on the server), 5 unknown branch or
  no such volume, 8 unmerged work, needs --force, 9 busy (a merge is running: try again),
  10 protected branch (with or without --force), 64 bad arguments
Example:
  bloom demo delete-branch experiment" },
    Cmd { name: "undelete-branch", group: "Branches and commits", summary: "bring back a deleted branch during its grace window",
        synopsis: "bloom VOLUME undelete-branch NAME",
        details: "Brings back a branch deleted with delete-branch, as it was, while its grace window lasts
(gc-status shows the time left). Needs BLOOMD_BRANCH_GC=1 on the server.

Exit codes: 0 back, 1 error (also: branch deletion is off on the server), 4 a branch or tag with this
  name exists now, 5 nothing to bring back (grace window over, already back, or never existed) or
  no such volume, 64 bad arguments
Example:
  bloom demo undelete-branch experiment" },
    Cmd { name: "gc-status", group: "Branches and commits", summary: "show deleted branches and what the server will free",
        synopsis: "bloom VOLUME gc-status [--json]",
        details: "Lists the deleted branches with the time left to bring them back, then the number of layers and
commits: in use, no longer used, being freed. Says so when branch deletion is off on the server.

Options:
  --json             one JSON object instead of the table
Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments
Example:
  bloom demo gc-status" },
    Cmd { name: "tag", group: "Tags", summary: "give a commit a permanent name",
        synopsis: "bloom VOLUME tag REF NAME [MESSAGE] [--flush DIR] [--strict]",
        details: "Names the commit REF points to (a branch: its current state). A tag never moves; it can be used
wherever a REF is accepted and mounted read-only. What a mount of this branch on this machine still
buffers is not in the tag: bloom warns about such mounts (a mount that answers it buffers nothing,
e.g. right after 'bloom flush', is not reported). Needs BLOOMD_TAGS=1 on the server.

Arguments:
  REF                a branch, a commit c<N> or a tag
  NAME               1-64 letters, digits, '.', '_' or '-', not of the form c<N>, not a branch name
  MESSAGE            optional free text, anywhere after NAME (quote it: one argument)
Options:
  --flush DIR        flush the mount on DIR first; no tag if that fails
  --strict           refuse instead of warning when this machine has another mount of the branch
                     that may still buffer data (the mount given to --flush does not count)
Exit codes: 0 tagged, 1 error (also: tags are off on the server), 4 NAME exists or is a branch or
  commit name, 5 unknown REF or no such volume, 6 invalid NAME, 7 --strict and a local mount of the
  branch that may still buffer data, 1 or 75 the flush of --flush DIR failed (nothing tagged), 64 bad arguments
  (two messages, an unknown option, --flush without DIR)
Example:
  bloom demo tag main v1.0 \"first release\" --flush ~/work" },
    Cmd { name: "tags", group: "Tags", summary: "list the tags",
        synopsis: "bloom VOLUME tags [--json]",
        details: "One line per tag: name, commit, time (UTC) and message.

Options:
  --json             a JSON array instead of the table
A server with tags off (BLOOMD_TAGS unset) still lists them: none, or those made while tags were on.
Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments
Example:
  bloom demo tags" },
    Cmd { name: "untag", group: "Tags", summary: "delete a tag (needs --force)",
        synopsis: "bloom VOLUME untag NAME --force",
        details: "Deletes a tag; the commit stays. --force is required because the name can then be created again
pointing at another commit, so whoever relies on the name may later get other files.

Exit codes: 0 deleted, 1 error (also: tags are off on the server), 5 unknown tag or no such volume,
  8 refused without --force, 64 bad arguments
Example:
  bloom demo untag v1.0 --force" },
    Cmd { name: "resolve", group: "Tags", summary: "show what a branch, tag or commit name points to",
        synopsis: "bloom VOLUME resolve REF",
        details: "Prints the kind of REF (branch, tag or commit), its commit and what a mount of it would serve.
A branch moves with every write; a tag or a commit never changes.

Exit codes: 0 ok, 1 error, 5 unknown REF or no such volume, 64 bad arguments
Example:
  bloom demo resolve v1.0" },
    Cmd { name: "volumes", group: "Volumes and quota", summary: "list the volumes the token can see, with size and quota",
        synopsis: "bloom volumes [--json]",
        details: "One line per volume: name, bytes stored in the database, number of records, quota (- for none) and
generation. Bytes in the object store are shown per volume by 'bloom VOLUME quota'.

Options:
  --json             a JSON array instead of the table
Exit codes: 0 ok, 1 error, 64 bad arguments
Example:
  bloom volumes" },
    Cmd { name: "quota", group: "Volumes and quota", summary: "show or set the storage quota of the volume",
        synopsis: "bloom VOLUME quota [--json]   |   bloom VOLUME quota set SIZE|none [--json]",
        details: "Shows the quota and what the volume uses (database records plus object store). Writes are refused
a little before the quota, so that deletions still work. 'set' needs an admin token.

Arguments:
  SIZE               bytes, or with K, M, G or T (powers of 1024: 10G = 10 GiB); none or 0 = no quota
Options:
  --json             one JSON object instead of the text
Exit codes: 0 ok, 1 error (also: set refused, not an admin token), 5 no such volume (quota never
  creates one), 64 bad SIZE or argument
Example:
  bloom demo quota set 10G" },
    Cmd { name: "delete-volume", group: "Volumes and quota", summary: "delete a volume and all its data, for good",
        synopsis: "bloom VOLUME delete-volume --yes",
        details: "Deletes every branch, commit and tag of the volume and its files in the object store. This cannot
be undone. Needs an admin token. If some stored objects could not be deleted, run it again.

Exit codes: 0 deleted (also: already deleted, leftover objects removed), 1 error (also: refused, not
  an admin token; objects left, run it again), 5 no such volume (nothing left of it), 8 refused
  without --yes, 64 bad arguments (only --yes is accepted)
Example:
  bloom scratch delete-volume --yes" },
    Cmd { name: "config", group: "Configuration and diagnostics", summary: "show which server bloom uses and where each setting comes from",
        synopsis: "bloom config",
        details: "Prints the config file and the url, ca and token_file in use, each with its source: an environment
variable (BLOOM_URL, BLOOM_CA, BLOOM_TOKEN_FILE) or the config file. Connects to nothing.

Exit codes: 0 url and token_file are set, 1 one of them is missing, 64 the config file is invalid or an
  argument was given
Example:
  bloom config" },
    Cmd { name: "s3probe", group: "Configuration and diagnostics", summary: "check the object store: upload, read back and verify",
        synopsis: "bloom VOLUME s3probe [--n N] [--size BYTES] [--par K] [--no-get] [--keep] [--put-only] [--reps N] [--ab MS] [--mem BYTES] [--json]",
        details: "Writes a test file s3probe-<seconds>-<nanoseconds>-<random> in the root of the volume's main branch
through the object store, reads it back, compares every byte (sha256 and crc32c), prints throughput and
latency, and deletes the file (also when interrupted with Ctrl-C or SIGTERM). Uses only the upload and
download links the server hands out. Needs an object store on the server. Before it starts, it removes
the s3probe-* test files of earlier probes that are more than 10 minutes old (also those kept with --keep).

Options:
  --n N              number of extents (default 8)
  --size BYTES       size of an extent, bytes or with k, m, g (powers of 1024; default: the server's
                     preferred size)
  --par K            parallel transfers, 1-32 (default 8)
  --no-get           do not read back
  --keep             keep the test file (a later probe removes it once it is 10 minutes old)
  --put-only         only upload and let the server confirm; creates no file
  --reps N           then N sequential PUTs and GETs of one extent: the latency distribution
  --ab MS            with --reps: alternate hedging off and a hedge after MS milliseconds
  --mem BYTES        at most this much data in flight (default 64m)
  --json             stdout carries only a JSON summary; progress, the OK line and failures go to stderr
Exit codes: 0 ok, 1 error or a mismatch, 5 no such volume, 11 the server has no object store,
  64 bad option or value (also: N x BYTES is not between one extent and 1 GiB), 130 / 143
  interrupted (test file removed)
Example:
  bloom demo s3probe --n 16 --size 4m" },
];
fn cmd_named(name: &str) -> Option<&'static Cmd> {
    CMDS.iter().find(|c| c.name == name)
}
/// `bloom help`: one line per command, by group, then how the server is chosen
fn overview() -> String {
    let mut o = String::from(
        "bloom: branches, commits and merges for a whole file system (the client of bloom-server)\n\nusage: bloom VOLUME COMMAND [ARGS]      a command on one volume\n       bloom COMMAND [ARGS]             umount, flush, volumes, config\n       bloom help [COMMAND]             this text, or the details of one command\n",
    );
    for g in GROUPS {
        o.push_str(&format!("\n{g}:\n"));
        for c in CMDS.iter().filter(|c| c.group == g) {
            o.push_str(&format!("  {:<16} {}\n", c.name, c.summary));
        }
    }
    o.push_str("\nThe server: BLOOM_URL, BLOOM_TOKEN_FILE and, for an https URL, BLOOM_CA; or the same as\n`url = ...`, `token_file = ...`, `ca = ...` lines in ~/.config/bloom/config (BLOOM_CONFIG names another\nfile). The environment wins; 'bloom config' shows what is used. Or give the server before any command:\n  bloom URL CA TOKEN-FILE VOLUME COMMAND [ARGS]       (CA: the CA certificate file, or - for http)\n\nExit codes: 0 ok, 1 error, 5 unknown name (a branch, tag, commit or volume), 64 usage; the others are\nlisted with each command. Results go to stdout, errors and diagnostics to stderr.\nRun 'bloom help COMMAND' (or 'bloom COMMAND --help') for the details of a command; reference: docs/CLI.md\n");
    o
}
fn command_help(c: &Cmd) -> String {
    format!("usage: {}\n{}\n\n{}\n", c.synopsis, c.summary, c.details)
}
/// a usage error of a known command: what is wrong, its synopsis and where its details are; exit 64
fn usage_exit(name: &str, msg: &str) -> ! {
    match cmd_named(name) {
        Some(c) => eprintln!(
            "bloom: {msg}\nusage: {}\n(bloom help {name} shows the details)",
            c.synopsis
        ),
        None => eprintln!("bloom: {msg}\n(bloom help lists the commands)"),
    }
    std::process::exit(64)
}
/// `tag REF NAME [MESSAGE] [--flush DIR] [--strict]`: the words after NAME, in any order -> (MESSAGE, --flush DIR, --strict). A second free word
/// (an unquoted message) or an unknown option is a usage error: silently dropping a word would make a tag without the message the user typed.
fn tag_args(rest: &[String]) -> Result<(Option<String>, Option<String>, bool), String> {
    let (mut msg, mut flush, mut strict, mut i) = (None::<String>, None, false, 0);
    while i < rest.len() {
        match rest[i].as_str() {
            "--flush" => {
                flush = Some(
                    rest.get(i + 1)
                        .filter(|d| !d.starts_with("--"))
                        .ok_or("tag: --flush needs a directory")?
                        .clone(),
                );
                i += 1;
            }
            "--strict" => strict = true,
            x if x.starts_with("--") => {
                return Err(format!("tag: unknown option '{x}' (only --flush DIR and --strict)"));
            }
            x => {
                if let Some(m) = &msg {
                    return Err(format!(
                        "tag: two messages ('{m}' and '{x}'): quote the MESSAGE as one argument"
                    ));
                }
                msg = Some(x.to_string());
            }
        }
        i += 1;
    }
    Ok((msg, flush, strict))
}
/// the options of `s3probe` (checked BEFORE any connection): sizes in bytes or with k, m, g (powers of 1024), counts as plain numbers
#[derive(Debug, PartialEq)]
struct ProbeOpts {
    n: u64,
    size: Option<u64>,
    par: u64,
    reps: u64,
    ab: u64,
    mem: u64,
    no_get: bool,
    keep: bool,
    put_only: bool,
    json: bool,
}
fn s3probe_args(rest: &[String]) -> Result<ProbeOpts, String> {
    let mut o = ProbeOpts {
        n: 8,
        size: None,
        par: 8,
        reps: 0,
        ab: 0,
        mem: 64 << 20,
        no_get: false,
        keep: false,
        put_only: false,
        json: false,
    };
    let mut i = 0;
    while i < rest.len() {
        let k = rest[i].as_str();
        match k {
            "--no-get" => o.no_get = true,
            "--keep" => o.keep = true,
            "--put-only" => o.put_only = true,
            "--json" => o.json = true,
            "--n" | "--par" | "--reps" | "--ab" | "--size" | "--mem" => {
                let v = rest.get(i + 1).ok_or_else(|| format!("s3probe: {k} needs a value"))?;
                i += 1;
                let size = matches!(k, "--size" | "--mem");
                let x = if size {
                    parse_size(v).filter(|_| v != "none")
                } else {
                    v.parse::<u64>().ok()
                }
                .ok_or_else(|| {
                    format!(
                        "s3probe: {k} '{v}' is not {}",
                        if size {
                            "a size (bytes, or with k, m, g: 4m = 4 MiB)"
                        } else {
                            "a number"
                        }
                    )
                })?;
                match k {
                    "--n" => o.n = x,
                    "--par" => o.par = x,
                    "--reps" => o.reps = x,
                    "--ab" => o.ab = x,
                    "--size" => o.size = Some(x),
                    _ => o.mem = x,
                }
            }
            x => return Err(format!("s3probe: unknown option '{x}'")),
        }
        i += 1;
    }
    if o.n == 0 {
        return Err("s3probe: --n must be at least 1".into());
    }
    if !(1..=32).contains(&o.par) {
        return Err(format!("s3probe: --par must be between 1 and 32, not {}", o.par));
    }
    if o.size == Some(0) || o.mem == 0 {
        return Err("s3probe: --size and --mem must be more than 0".into());
    }
    if o.size.is_some_and(|s| o.n.saturating_mul(s) > 1 << 30) {
        return Err("s3probe: --n x --size must be at most 1 GiB".into());
    }
    Ok(o)
}
/// the arguments after the command name (a[6..]) of a volume command, checked BEFORE any connection; Err = a usage error (exit 64).
/// An argument a command does not use is never ignored silently: it is usually a typo (--forse) or a word that was meant elsewhere.
fn check_args(cmd: &str, rest: &[String]) -> Result<(), String> {
    let plain = |npos: usize, flags: &[&str]| -> Result<(), String> {
        match rest.iter().skip(npos).find(|x| !flags.contains(&x.as_str())) {
            None => Ok(()),
            Some(bad) if bad.starts_with('-') => Err(format!(
                "{cmd}: unknown option '{bad}'{}",
                if flags.is_empty() {
                    String::new()
                } else {
                    format!(" (only {} is accepted)", flags.join(", "))
                }
            )),
            Some(bad) => Err(format!("{cmd}: unexpected argument '{bad}'")),
        }
    };
    match cmd {
        "list" => plain(0, &[]),
        "tags" | "volumes" | "gc-status" => plain(0, &["--json"]),
        "branch" | "commit" => plain(2, &[]),
        "resolve" | "undelete-branch" => plain(1, &[]),
        "untag" | "delete-branch" => plain(1, &["--force"]),
        "delete-volume" => plain(0, &["--yes"]),
        "diff" => {
            if let Some(l) = rest.get(2) {
                if l.parse::<u32>().is_err() {
                    return Err(format!("diff: LIMIT must be a number of lines, not '{l}'"));
                }
            }
            plain(4, &[])
        }
        "quota" => match rest.first().map(String::as_str) {
            None => Ok(()),
            Some("--json") => plain(1, &[]),
            Some("set") => {
                if rest.get(1).and_then(|x| parse_size(x)).is_none() {
                    Err("quota set: expected a size (bytes, or 500M, 10G, 1T) or 'none'".into())
                } else {
                    plain(2, &["--json"])
                }
            }
            Some(x) => Err(format!("quota: unknown argument '{x}'")),
        },
        "merge" => match rest
            .iter()
            .skip(2)
            .find(|x| x.as_str() != "--lines" && x.as_str() != "--lines=union")
        {
            Some(bad) => Err(format!(
                "merge: unknown argument '{bad}' (only --lines and --lines=union are accepted)"
            )),
            None => Ok(()),
        },
        "tag" => {
            if let Some(bad) = rest.iter().take(2).find(|x| x.starts_with("--")) {
                return Err(format!("tag: '{bad}' is where the REF or the tag NAME is expected"));
            }
            tag_args(rest.get(2..).unwrap_or(&[])).map(|_| ())
        }
        "s3probe" => s3probe_args(rest).map(|_| ()),
        _ => Ok(()),
    }
}
/// `umount DIR [--lazy]` / `flush DIR`: exactly one directory and only the given options, in any order
fn local_dir_arg(cmd: &str, rest: &[String], flags: &[&str]) -> Result<String, String> {
    if let Some(bad) = rest
        .iter()
        .find(|x| x.starts_with("--") && !flags.contains(&x.as_str()))
    {
        return Err(format!("{cmd}: unknown option '{bad}'"));
    }
    let dirs: Vec<&String> = rest.iter().filter(|x| !flags.contains(&x.as_str())).collect();
    match dirs.as_slice() {
        [d] => Ok(d.to_string()),
        [] => Err(format!("{cmd}: missing the mount point")),
        [_, x, ..] => Err(format!("{cmd}: unexpected argument '{x}' (one mount point)")),
    }
}
/// The help of a command line, decided WITHOUT any server: `bloom`, `bloom -h|--help|help [COMMAND]`, `bloom [URL CA TOKEN-FILE] [VOLUME] COMMAND ... --help|-h`.
/// Some((exit code, text)): 0 = the help (stdout), 64 = no command or an unknown one (stderr). None = not a help request: run the command.
/// `help` in first place is never a volume name in the short form (the long form `bloom URL CA TOKEN-FILE help ...` still reaches a volume called help).
fn help_text(args: &[String]) -> Option<(i32, String)> {
    let long = args
        .first()
        .is_some_and(|x| x.starts_with("http://") || x.starts_with("https://"));
    let rest = if long { args.get(3..).unwrap_or(&[]) } else { args };
    let is_help = |x: &str| x == "--help" || x == "-h";
    let unknown = |x: &str| {
        (
            64,
            format!("bloom: unknown command '{x}' (bloom help lists the commands)\n"),
        )
    };
    match rest.first().map(String::as_str) {
        None if long => return None,
        None => return Some((64, overview())),
        Some("help") if !long => {
            return Some(match rest.get(1) {
                None => (0, overview()),
                Some(x) => cmd_named(x).map_or_else(|| unknown(x), |c| (0, command_help(c))),
            });
        }
        Some(x) if is_help(x) => return Some((0, overview())),
        _ => {}
    }
    if !rest.iter().any(|x| is_help(x)) {
        return None;
    }
    // `bloom COMMAND --help` (umount, flush, config, volumes, or a volume command without its volume) or `bloom VOLUME COMMAND --help`
    let name = if cmd_named(&rest[0]).is_some() {
        &rest[0]
    } else {
        rest.get(1).map_or("", String::as_str)
    };
    if is_help(name) {
        return Some((0, overview()));
    }
    Some(cmd_named(name).map_or_else(|| unknown(name), |c| (0, command_help(c))))
}
/// errno of the server's x-errno trailer in words
fn errno_words(n: &str) -> &'static str {
    match n {
        "1" => "operation not permitted",
        "2" => "not found (no such branch, commit or volume for this token)",
        "13" => "permission denied (read-only token?)",
        "16" => "busy (another merge or operation in progress; try again)",
        "17" => "already exists",
        "22" => {
            "invalid argument (bad branch name? letters, digits . _ - only, up to 64, not starting with a dot, not like c1/c25)"
        }
        "27" => "too large (commit and merge in smaller steps)",
        "28" => "no space",
        _ => "see the errno number",
    }
}
/// the volume of the command line (a[4]; empty for `volumes`), for the report of an unknown volume
static VOLUME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
/// the server knows no such volume (NotFound "no such volume": a command that only reads, or one that never creates a volume, on a name with no volume;
/// nothing was created): one line and exit 5, like every other unknown name. Called first by every error report (fail, tag_fail, bgc_fail), so it holds for every command.
fn unknown_volume_exit(st: &tonic::Status) {
    if !bloom_fs::is_no_such_volume(st) {
        return;
    }
    eprintln!(
        "bloom: {}",
        bloom_fs::no_such_volume_msg(VOLUME.get().map_or("", String::as_str))
    );
    std::process::exit(5)
}
/// one readable error line + the x-* trailers; exit code 3 for 'too large', 5 no such volume, else 1
fn fail(st: &tonic::Status) -> ! {
    unknown_volume_exit(st);
    let en = st
        .metadata()
        .get("x-errno")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    eprintln!(
        "Error: {:?}: {}{}",
        st.code(),
        st.message(),
        en.as_deref()
            .map(|n| format!(" -> {}", errno_words(n)))
            .unwrap_or_default()
    );
    let tr: Vec<String> = st
        .metadata()
        .iter()
        .filter_map(|kv| match kv {
            tonic::metadata::KeyAndValueRef::Ascii(k, v) if k.as_str().starts_with("x-") => {
                Some(format!("{}={}", k.as_str(), v.to_str().unwrap_or("?")))
            }
            _ => None,
        })
        .collect();
    if !tr.is_empty() {
        eprintln!("trailers: {}", tr.join(" "));
    }
    std::process::exit(if st.code() == tonic::Code::ResourceExhausted {
        3
    } else {
        1
    });
}
/// exit-2 hint: a path-level merge refused two edits of the same TEXT file; `--lines` can merge edits that do not overlap. For the reasons
/// `--lines` can resolve, on paths that look like text: "both modified" (edited in place on both sides), and "both changed" /
/// "delete vs modify", which is what a file replaced by save-and-rename (sed -i, many editors) on both sides / on one side gives:
/// the server line-merges those too. A real deletion also reads "delete vs modify"; `--lines` then reports it again, unchanged.
fn lines_hint(lines: bool, union: bool, conflicts: &[pb::Conflict]) -> Option<String> {
    if union {
        return None;
    }
    if lines {
        // plain --lines: a hunk whose BASE range is empty ("base 31(none)") is two insertions at the same place
        let n = conflicts
            .iter()
            .filter(|c| {
                c.reason.starts_with("both modified lines")
                    && c.reason.contains("base ")
                    && c.reason.split(" / ").next().map_or(false, |b| b.contains("(none)"))
            })
            .count();
        if n == 0 {
            return None;
        }
        return Some(format!(
            "bloom: hint: {n} file(s): both sides inserted at the same place: retry with --lines=union to keep both (target's lines first, then the source's; run your tests afterwards)"
        ));
    }
    const BIN: &[&str] = &[
        "png", "jpg", "jpeg", "gif", "webp", "ico", "pdf", "zip", "gz", "tgz", "bz2", "xz", "zst", "tar", "7z", "jar",
        "whl", "so", "o", "a", "dll", "exe", "bin", "class", "pyc", "sqlite", "db", "wasm", "mp3", "mp4", "mov", "ttf",
        "woff", "woff2",
    ];
    let texty = |p: &str| {
        let ext = p
            .rsplit('/')
            .next()
            .unwrap_or(p)
            .rsplit_once('.')
            .map(|(_, e)| e.to_ascii_lowercase());
        !ext.map_or(false, |e| BIN.contains(&e.as_str()))
    };
    const LINE_MERGEABLE: &[&str] = &["both modified", "both changed", "delete vs modify"];
    let n = conflicts
        .iter()
        .filter(|c| LINE_MERGEABLE.contains(&c.reason.as_str()) && texty(&c.path))
        .count();
    if n == 0 {
        return None;
    }
    Some(format!(
        "bloom: hint: {n} conflicting path(s) look like text files changed on both sides (edited in place or replaced by save-and-rename): retry with --lines to merge non-overlapping edits (all-or-nothing; a real deletion stays a conflict; run your tests afterwards)"
    ))
}
/// the bytes a probe wrote at file offset `off` (extents are `elen` bytes each, back to back)
fn whole(bufs: &[Vec<u8>], elen: u64, off: u64, len: u64) -> Vec<u8> {
    let mut o = Vec::with_capacity(len as usize);
    let mut p = off;
    while (o.len() as u64) < len {
        let e = (p / elen) as usize;
        let w = (p % elen) as usize;
        let take = ((elen - w as u64).min(len - o.len() as u64)) as usize;
        o.extend_from_slice(&bufs[e][w..w + take]);
        p += take as u64;
    }
    o
}
async fn amain(a: Vec<String>) {
    let mut a = a;
    // `bloom URL CA TOKEN volumes [--json]`: no volume argument; an empty one is put in its place so the commands below keep their positions
    if a.len() >= 5 && a[4] == "volumes" && a.get(5).is_none_or(|x| x.starts_with("--")) {
        a.insert(4, String::new());
    }
    if a.len() < 6 {
        eprint!("bloom: missing the volume or the command\n\n{}", overview());
        std::process::exit(64);
    }
    let need = match a[5].as_str() {
        "list" | "tags" | "volumes" | "quota" | "delete-volume" => 6,
        "branch" | "commit" | "diff" | "merge" | "tag" => 8,
        "untag" | "resolve" | "delete-branch" | "undelete-branch" | "mount" => 7,
        _ => 6,
    };
    if !matches!(
        a[5].as_str(),
        "list"
            | "branch"
            | "commit"
            | "diff"
            | "merge"
            | "tag"
            | "tags"
            | "untag"
            | "resolve"
            | "s3probe"
            | "delete-branch"
            | "undelete-branch"
            | "gc-status"
            | "volumes"
            | "quota"
            | "delete-volume"
            | "mount"
    ) {
        eprintln!("bloom: unknown command '{}' (bloom help lists the commands)", a[5]);
        std::process::exit(64);
    }
    if a.len() < need {
        usage_exit(&a[5], &format!("{}: missing arguments", a[5]));
    }
    // merge: opt-in line-level merge, `--lines` only; anything else after TARGET is a usage error (ignoring it silently would hide a typo such as --line). Checked BEFORE any connection.
    if a[5] == "merge" {
        if let Some(bad) = a.iter().skip(6).take(2).find(|x| x.starts_with("--")) {
            eprintln!(
                "bloom: merge: '{bad}' is where a branch name is expected; the form is: merge SOURCE TARGET [--lines[=union]]\n(bloom help merge shows the details)"
            );
            std::process::exit(64);
        }
    }
    // every command: arguments it does not use, bad numbers and sizes, unknown options = a usage error BEFORE any connection
    if let Err(m) = check_args(&a[5], &a[6..]) {
        usage_exit(&a[5], &m);
    }
    // untag without --force is refused BEFORE any call (the server refuses too): a deleted tag can later be re-created pointing elsewhere
    if a[5] == "untag" && !a.iter().skip(7).any(|x| x == "--force") {
        eprintln!(
            "bloom: refusing to delete tag '{}': deletion needs --force; a deleted tag can later be re-created pointing elsewhere",
            a[6]
        );
        std::process::exit(8);
    }
    // delete-volume is irreversible: it needs --yes, refused BEFORE any connection
    if a[5] == "delete-volume" && !a.iter().skip(6).any(|x| x == "--yes") {
        eprintln!(
            "bloom: refusing to delete volume '{}': this deletes ALL its branches, commits, tags and stored objects for good; add --yes",
            a[4]
        );
        std::process::exit(8);
    }
    // delete-branch: main is never deletable (the server refuses too): exit 10, protected, with or without --force
    if a[5] == "delete-branch" && a[6] == "main" {
        eprintln!(
            "bloom: refusing to delete 'main': it is a protected branch (main and the default branch cannot be deleted)"
        );
        std::process::exit(10);
    }
    // merge: BLOOM_MERGE_RETRIES (old name BLOOMD_MERGE_RETRIES) must be a number of attempts; a typo is a usage error BEFORE any connection, never a silent default
    if a[5] == "merge" {
        if let Err(m) = merge_retries() {
            eprintln!("bloom: {m}");
            std::process::exit(64);
        }
    }
    let _ = VOLUME.set(a[4].clone());
    if let Err(e) = run(a).await {
        match e.downcast_ref::<tonic::Status>() {
            Some(st) => fail(st),
            None => {
                eprintln!("Error: {e}");
                std::process::exit(1);
            }
        }
    }
}
/// Where `bloom` finds its server when the command line does not start with a URL: BLOOM_URL / BLOOM_CA / BLOOM_TOKEN_FILE, else the config file
/// ($BLOOM_CONFIG, else $XDG_CONFIG_HOME/bloom/config, else ~/.config/bloom/config) with `url = ...`, `ca = ...`, `token_file = ...` lines. The environment wins.
#[derive(Default, Debug, PartialEq)]
struct ClientConf {
    url: Option<(String, String)>,
    ca: Option<(String, String)>,
    token_file: Option<(String, String)>,
    file: Option<std::path::PathBuf>,
}
/// an environment variable that is set AND not empty (an empty XDG_CONFIG_HOME or HOME counts as unset, as the XDG spec says)
fn env_set(k: &str) -> Option<std::ffi::OsString> {
    std::env::var_os(k).filter(|v| !v.is_empty())
}
fn conf_path() -> Option<std::path::PathBuf> {
    conf_path_from(env_set("BLOOM_CONFIG"), env_set("XDG_CONFIG_HOME"), env_set("HOME"))
}
fn conf_path_from(
    bloom_config: Option<std::ffi::OsString>,
    xdg: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
) -> Option<std::path::PathBuf> {
    let nz = |v: Option<std::ffi::OsString>| v.filter(|v| !v.is_empty());
    if let Some(p) = nz(bloom_config) {
        return Some(p.into());
    }
    let base = nz(xdg)
        .map(std::path::PathBuf::from)
        .or_else(|| nz(home).map(|h| std::path::PathBuf::from(h).join(".config")))?;
    Some(base.join("bloom").join("config"))
}
/// `~/x` -> $HOME/x; a relative path is relative to the config file's directory
fn conf_value_path(v: &str, dir: &std::path::Path) -> String {
    conf_value_path_with(v, dir, env_set("HOME"))
}
fn conf_value_path_with(v: &str, dir: &std::path::Path, home: Option<std::ffi::OsString>) -> String {
    if let (Some(rest), Some(h)) = (v.strip_prefix("~/"), home.filter(|h| !h.is_empty())) {
        return std::path::Path::new(&h).join(rest).to_string_lossy().into_owned();
    }
    if v == "-" || v.contains("://") || std::path::Path::new(v).is_absolute() {
        return v.to_string();
    }
    dir.join(v).to_string_lossy().into_owned()
}
/// the `key = value` lines of a config file (`#` comments, optional quotes); unknown keys are an error
fn parse_conf(text: &str, dir: &std::path::Path, src: &str) -> Result<ClientConf, String> {
    let mut c = ClientConf::default();
    for (n, line) in text.lines().enumerate() {
        let line = line.split_once('#').map_or(line, |(a, _)| a).trim();
        if line.is_empty() {
            continue;
        }
        let (k, v) = line
            .split_once('=')
            .ok_or_else(|| format!("{src}:{}: expected `key = value`", n + 1))?;
        let v = v.trim().trim_matches('"').to_string();
        let slot = match k.trim() {
            "url" => &mut c.url,
            "ca" => &mut c.ca,
            "token_file" => &mut c.token_file,
            other => return Err(format!("{src}:{}: unknown key '{other}' (url, ca, token_file)", n + 1)),
        };
        *slot = Some((
            if k.trim() == "url" { v } else { conf_value_path(&v, dir) },
            src.to_string(),
        ));
    }
    Ok(c)
}
fn client_conf() -> Result<ClientConf, String> {
    let mut c = ClientConf::default();
    if let Some(p) = conf_path() {
        if let Ok(text) = std::fs::read_to_string(&p) {
            c = parse_conf(
                &text,
                p.parent().unwrap_or(std::path::Path::new(".")),
                &p.to_string_lossy(),
            )?;
            c.file = Some(p);
        }
    }
    for (var, slot) in [
        ("BLOOM_URL", &mut c.url),
        ("BLOOM_CA", &mut c.ca),
        ("BLOOM_TOKEN_FILE", &mut c.token_file),
    ] {
        if let Ok(v) = std::env::var(var) {
            if !v.is_empty() {
                *slot = Some((v, var.to_string()));
            }
        }
    }
    Ok(c)
}
/// `bloom VOLUME COMMAND ...` / `bloom volumes`: the URL, CA and token file of the config go in front, so every command below sees the full form
fn with_conf(mut a: Vec<String>) -> Vec<String> {
    let first = a.get(1).map(String::as_str).unwrap_or("");
    if first.starts_with("http://")
        || first.starts_with("https://")
        || matches!(first, "" | "umount" | "flush" | "config" | "-h" | "--help")
    {
        return a;
    }
    let c = match client_conf() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("bloom: {e}");
            std::process::exit(64);
        }
    };
    let (Some((url, _)), Some((tok, _))) = (c.url, c.token_file) else {
        eprintln!(
            "bloom: no server configured. Either give it on the command line (bloom URL CA TOKEN-FILE VOLUME COMMAND), or set BLOOM_URL and BLOOM_TOKEN_FILE (and BLOOM_CA for https), or write them in {} as `url = ...`, `token_file = ...`, `ca = ...`.",
            conf_path().map_or("~/.config/bloom/config".into(), |p| p.to_string_lossy().into_owned())
        );
        std::process::exit(64);
    };
    let ca = c.ca.map_or_else(|| "-".to_string(), |(v, _)| v);
    a.splice(1..1, [url, ca, tok]);
    a
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    // help first: it needs no server, no config file and no connection
    if let Some((code, text)) = help_text(args.get(1..).unwrap_or(&[])) {
        if code == 0 {
            print!("{text}");
        } else {
            eprint!("{text}");
        }
        std::process::exit(code);
    }
    // short form: an unknown command is reported before the server settings are looked up
    if let (Some(v), Some(x)) = (args.get(1), args.get(2)) {
        if !v.contains("://") && cmd_named(v).is_none() && cmd_named(x).is_none() {
            eprintln!("bloom: unknown command '{x}' (bloom help lists the commands)");
            std::process::exit(64);
        }
    }
    let a: Vec<String> = with_conf(args);
    // `bloom config`: what the short form would use, and where each value comes from
    if a.get(1).map(String::as_str) == Some("config") {
        if let Some(x) = a.get(2) {
            usage_exit(
                "config",
                &format!("config: unexpected argument '{x}' (config takes none)"),
            );
        }
        match client_conf() {
            Ok(c) => {
                println!(
                    "config file: {}",
                    match (&c.file, conf_path()) {
                        (Some(p), _) => p.to_string_lossy().into_owned(),
                        (None, Some(p)) => format!("{} (absent)", p.to_string_lossy()),
                        _ => "-".into(),
                    }
                );
                for (k, v) in [("url", &c.url), ("ca", &c.ca), ("token_file", &c.token_file)] {
                    println!(
                        "{k:<11} {}",
                        v.as_ref()
                            .map_or("(not set)".to_string(), |(v, src)| format!("{v}   [{src}]"))
                    );
                }
                std::process::exit(if c.url.is_some() && c.token_file.is_some() {
                    0
                } else {
                    1
                });
            }
            Err(e) => {
                eprintln!("bloom: {e}");
                std::process::exit(64);
            }
        }
    }
    // mount / umount run BEFORE any tokio runtime exists: the mount forks into the background and must not do it with runtime threads alive
    if a.len() >= 2 && a[1] == "umount" {
        let dir = match local_dir_arg("umount", &a[2..], &["--lazy"]) {
            Ok(d) => d,
            Err(m) => usage_exit("umount", &m),
        };
        #[cfg(feature = "fuse")]
        {
            std::process::exit(bloom_fs::mount::umount(&dir, a.iter().skip(2).any(|x| x == "--lazy")));
        }
        #[cfg(not(feature = "fuse"))]
        {
            eprintln!("bloom was built without the 'fuse' feature: no umount helper");
            std::process::exit(1);
        }
    }
    if a.len() >= 2 && a[1] == "flush" {
        let dir = match local_dir_arg("flush", &a[2..], &[]) {
            Ok(d) => d,
            Err(m) => usage_exit("flush", &m),
        };
        #[cfg(feature = "fuse")]
        {
            std::process::exit(bloom_fs::mount::flush_mount(&dir));
        }
        #[cfg(not(feature = "fuse"))]
        {
            eprintln!("bloom was built without the 'fuse' feature: no mounts, nothing to flush");
            std::process::exit(1);
        }
    }
    if a.len() >= 7 && a[5] == "mount" {
        #[cfg(feature = "fuse")]
        {
            match bloom_fs::mount::parse(&a) {
                Ok(o) => std::process::exit(bloom_fs::mount::run(o)),
                Err(e) => usage_exit("mount", &format!("mount: {e}")),
            }
        }
        #[cfg(not(feature = "fuse"))]
        {
            eprintln!("bloom was built without the 'fuse' feature: no mount command");
            std::process::exit(1);
        }
    }
    match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt.block_on(amain(a)),
        Err(e) => {
            eprintln!("bloom: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    }
}
/// gRPC status of a tag call -> the readable line (stderr) and the exit code: 4 exists/collides, 5 unknown, 6 invalid name, 8 deletion needs force; Unimplemented = a server without tags; anything else: the generic report
fn tag_fail(st: &tonic::Status, what: &str, name: &str) -> Box<dyn std::error::Error> {
    use tonic::Code::*;
    unknown_volume_exit(st);
    let en = st.metadata().get("x-errno").and_then(|v| v.to_str().ok()).unwrap_or("");
    let (code, text) = match (st.code(), en) {
        (_, "17") | (AlreadyExists, _) => (4, format!("bloom: tag '{name}' already exists or collides with a branch or commit name: tags cannot be moved; use another name (bloom ... tags lists them)")),
        (_, "22") | (InvalidArgument, _) => (6, format!("bloom: invalid tag name '{name}': use 1-64 letters, digits . _ - and not the form c<number>")),
        (PermissionDenied, "1") => (8, format!("bloom: the server refused to delete tag '{name}': deletion needs --force ({})", st.message())),
        (Unimplemented, _) => (1, "bloom: this server has no tags (an older server, or tags are not enabled on it: the server needs BLOOMD_TAGS=1)".to_string()),
        (_, "2") | (NotFound, _) => (5, format!("bloom: unknown tag, branch or commit '{what}' (bloom ... tags lists the tags)")),
        _ => fail(st),
    };
    eprintln!("{text}");
    std::process::exit(code)
}
/// a refusal of DeleteBranch for a PROTECTED branch (exit 10), as opposed to "unmerged work, needs --force" (exit 8). Both come as PermissionDenied / x-errno 1
/// with the same message from today's server, so: a trailer `x-reason: protected` or a message that says "protected" (a server that tells them apart), the name
/// main, or a refusal although --force was given (unmerged work is never refused with --force) is protected; anything else is unmerged work.
fn delete_refusal_is_protected(st: &tonic::Status, name: &str, force: bool) -> bool {
    let reason = st
        .metadata()
        .get("x-reason")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if reason == "unmerged" {
        return false;
    }
    reason == "protected" || st.message().contains("protected") || name == "main" || force
}
/// gRPC status of a branch-delete call -> readable line + exit code: 4 name taken (undelete), 5 unknown / grace over, 8 unmerged work needs --force, 9 busy (retryable), 10 protected branch; Unimplemented = a server with branch GC off
fn bgc_fail(st: &tonic::Status, name: &str, undelete: bool, force: bool) -> Box<dyn std::error::Error> {
    use tonic::Code::*;
    unknown_volume_exit(st);
    let en = st.metadata().get("x-errno").and_then(|v| v.to_str().ok()).unwrap_or("");
    let (code, text) = match (st.code(), en) {
        (Unimplemented, _) => (
            1,
            "bloom: this server does not delete branches (branch GC is off: the server needs BLOOMD_BRANCH_GC=1)"
                .to_string(),
        ),
        (_, "17") | (AlreadyExists, _) => (
            4,
            format!(
                "bloom: cannot undelete '{name}': a branch or tag with this name exists now; pick the live one or delete it first"
            ),
        ),
        (_, "2") | (NotFound, _) => (
            5,
            if undelete {
                format!(
                    "bloom: no deleted branch '{name}' to bring back: the grace window is over (the GC removed it), it is already back, or the name never existed (bloom ... gc-status lists the pending ones)"
                )
            } else {
                format!("bloom: unknown branch '{name}' (bloom ... list shows the branches)")
            },
        ),
        (_, "16") | (_, "11") => (
            9,
            format!("bloom: branch '{name}' is busy (a merge into it or from it is running): try again in a moment"),
        ),
        (_, "1") | (PermissionDenied, _) if delete_refusal_is_protected(st, name, force) => (
            10,
            format!(
                "bloom: the server refuses to delete '{name}': it is a protected branch (main and the default branch cannot be deleted) ({})",
                st.message()
            ),
        ),
        (_, "1") | (PermissionDenied, _) => (
            8,
            format!(
                "bloom: branch '{name}' holds work that no other branch or commit contains: deleting it needs --force (it stays recoverable with undelete-branch during the grace window) ({})",
                st.message()
            ),
        ),
        _ => fail(st),
    };
    eprintln!("{text}");
    std::process::exit(code)
}
/// how many times `merge` tries when the server answers busy: BLOOM_MERGE_RETRIES, else the old name BLOOMD_MERGE_RETRIES, else 20 (an empty value counts as unset).
/// Err = the value is not a number (checked in amain before any connection: exit 64).
fn merge_retries() -> Result<u32, String> {
    merge_retries_from(|k| std::env::var(k).ok())
}
fn merge_retries_from(get: impl Fn(&str) -> Option<String>) -> Result<u32, String> {
    match ["BLOOM_MERGE_RETRIES", "BLOOMD_MERGE_RETRIES"]
        .iter()
        .find_map(|k| get(k).filter(|v| !v.is_empty()).map(|v| (*k, v)))
    {
        None => Ok(20),
        Some((k, v)) => v
            .trim()
            .parse::<u32>()
            .map_err(|_| format!("{k}='{v}' is not a number of attempts (a whole number, e.g. {k}=20)")),
    }
}
/// `none` / `0` = no limit (0); else bytes with an optional binary suffix K, M, G, T (`10G` = 10 GiB).
fn parse_size(s: &str) -> Option<u64> {
    if s == "none" {
        return Some(0);
    }
    let (n, mul) = match s.char_indices().last()? {
        (i, 'K' | 'k') => (&s[..i], 1u64 << 10),
        (i, 'M' | 'm') => (&s[..i], 1 << 20),
        (i, 'G' | 'g') => (&s[..i], 1 << 30),
        (i, 'T' | 't') => (&s[..i], 1 << 40),
        _ => (s, 1),
    };
    n.parse::<u64>().ok()?.checked_mul(mul)
}
/// 1.5 GiB, 640 KiB, 12 B
fn human(b: i64) -> String {
    if b < 0 {
        return "?".into();
    }
    let units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let (mut v, mut u) = (b as f64, 0);
    while v >= 1024.0 && u < units.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{b} B")
    } else {
        format!("{v:.1} {}", units[u])
    }
}
/// two different sizes never shown as the same rounded text: 1 decimal, else 2, else 3, else exact bytes
fn human_pair(x: i64, y: i64) -> (String, String) {
    if x == y || human(x) != human(y) {
        return (human(x), human(y));
    }
    for d in [2usize, 3] {
        let f = |b: i64| {
            let (mut v, mut u) = (b as f64, 0);
            let units = ["B", "KiB", "MiB", "GiB", "TiB"];
            while v >= 1024.0 && u < units.len() - 1 {
                v /= 1024.0;
                u += 1;
            }
            if u == 0 {
                format!("{b} B")
            } else {
                format!("{v:.d$} {}", units[u])
            }
        };
        if f(x) != f(y) {
            return (f(x), f(y));
        }
    }
    (format!("{x} B"), format!("{y} B"))
}
fn quota_print(q: &pb::QuotaInfo, json: bool) {
    if json {
        println!(
            "{{\"volume\":{},\"limit_bytes\":{},\"usage_bytes\":{},\"record_bytes\":{},\"external_bytes\":{},\"records\":{},\"nominal_bytes\":{}}}",
            jstr(&q.volume),
            q.limit_bytes,
            q.usage_bytes,
            q.record_bytes,
            q.external_bytes,
            q.records,
            q.nominal_bytes
        );
        return;
    }
    if q.limit_bytes == 0 {
        println!(
            "volume {}: no quota; usage {} ({} in records, {} in the object store)",
            q.volume,
            human(q.usage_bytes),
            human(q.record_bytes),
            human(q.external_bytes)
        );
        return;
    }
    let (limit, refused) = human_pair(q.limit_bytes as i64, q.nominal_bytes as i64);
    println!(
        "volume {}: quota {limit} (writes refused past {refused}, the rest is kept for deletions)",
        q.volume
    );
    println!(
        "usage {} = {:.1} % ({} in {} records, {} in the object store)",
        human(q.usage_bytes),
        100.0 * q.usage_bytes as f64 / q.nominal_bytes.max(1) as f64,
        human(q.record_bytes),
        q.records,
        human(q.external_bytes)
    );
}
/// one readable summary of a merge answer; a refused merge lists its conflicts (path: reason)
fn merge_print(r: &pb::MergeResp, source: &str, target: &str) {
    if r.applied {
        if r.up_to_date {
            println!("{target} is already up to date with {source}");
        } else if r.fast_forwarded {
            println!("merged {source} into {target} (fast-forward)");
        } else {
            let mut extra = String::new();
            if r.auto_resolved > 0 {
                extra.push_str(&format!(", {} resolved automatically", r.auto_resolved));
            }
            if r.lines_merged > 0 {
                extra.push_str(&format!(", {} merged line by line", r.lines_merged));
            }
            if r.lines_union > 0 {
                extra.push_str(&format!(" ({} with the union rule)", r.lines_union));
            }
            println!(
                "merged {source} into {target}: {} changed path(s){extra}{}",
                r.changed_paths,
                if r.commit_id.is_empty() {
                    String::new()
                } else {
                    format!(" (commit {})", r.commit_id)
                }
            );
        }
        return;
    }
    let total = r.conflicts_total.max(r.conflicts.len() as u64);
    println!("merge of {source} into {target} refused: {total} conflict(s), nothing was applied");
    for c in &r.conflicts {
        println!("  {}: {}", c.path, c.reason);
    }
    if total > r.conflicts.len() as u64 {
        println!("  ... and {} more", total - r.conflicts.len() as u64);
    }
}
fn grace_words(s: i64) -> String {
    if s >= 86400 {
        format!("{}d {}h", s / 86400, s % 86400 / 3600)
    } else if s >= 3600 {
        format!("{}h {}m", s / 3600, s % 3600 / 60)
    } else {
        format!("{}m {}s", s / 60, s % 60)
    }
}
fn jstr(s: &str) -> String {
    let mut o = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}
/// 2026-11-09T14:02:11Z from nanoseconds since the epoch (civil-from-days, no time crate)
fn iso(ns: i64) -> String {
    let s = ns.div_euclid(1_000_000_000);
    let days = s.div_euclid(86400);
    let rem = s.rem_euclid(86400);
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        if m <= 2 { y + 1 } else { y },
        m,
        d,
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}
/// before a tag: `--flush DIR` flushes that mount first (the tag is not made if the flush fails); then every OTHER local mount of the same volume and branch is reported: what it still buffers is NOT in the tag. `--strict` refuses (exit 7) instead of only warning.
fn tag_preflight(volume: &str, rf: &str, flush_dir: Option<&str>, strict: bool) -> bool {
    #[cfg(feature = "fuse")]
    {
        let flushed = flush_dir
            .and_then(|d| std::fs::canonicalize(d).ok())
            .map(|p| p.to_string_lossy().to_string());
        if let Some(d) = flush_dir {
            let c = bloom_fs::mount::flush_mount(d);
            if c != 0 {
                eprintln!("bloom: NOT tagging: the flush of {d} failed (exit {c})");
                std::process::exit(c);
            }
        }
        // BLOOM_PROC_MOUNTS: another file in the format of /proc/mounts (tests only)
        let text =
            std::fs::read_to_string(std::env::var_os("BLOOM_PROC_MOUNTS").unwrap_or_else(|| "/proc/mounts".into()))
                .unwrap_or_default();
        let mut warned = 0;
        for (mp, vol, ses) in bloom_fs::mount::local_mounts(&text) {
            if vol != volume || (ses != rf && !(ses == "main" && rf == "main")) || Some(&mp) == flushed.as_ref() {
                continue;
            }
            // a mount that answers it buffers nothing (`pending 0 0` on its control socket, e.g. right after `bloom flush`) has nothing that could miss
            // from the tag; a mount that does not answer (another user's, or an older bloom without the `pending` request) counts as buffered
            let pending = bloom_fs::mount::mount_pending(&mp);
            if pending == Some((0, 0)) {
                continue;
            }
            warned += 1;
            let what = match pending {
                Some((b, n)) => format!("it still buffers {} in {n} item(s)", human(b as i64)),
                None => "it did not say whether it still buffers data".to_string(),
            };
            eprintln!(
                "bloom: warning: this host has a mount of {vol}/{ses} at {mp} and {what}; what it buffers (file data not yet uploaded, the write buffer, queued operations) is NOT in the tag: run 'bloom flush {mp}' first (or pass --flush {mp})"
            );
        }
        if warned > 0 && strict {
            eprintln!("bloom: NOT tagging (--strict): {warned} local mount(s) of the branch may still buffer data");
            std::process::exit(7);
        }
        return flush_dir.is_some();
    }
    #[cfg(not(feature = "fuse"))]
    {
        let _ = (volume, rf, strict);
        if flush_dir.is_some() {
            eprintln!("bloom was built without the 'fuse' feature: --flush is not available");
            std::process::exit(1);
        }
        false
    }
}
async fn run(a: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    // https:// = TLS with the given CA; http:// (tests, local fakes) = plain h2, the CA argument is ignored
    let ep = Endpoint::from_shared(a[1].clone())?;
    let ch = if a[1].starts_with("https://") {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(std::fs::read(&a[2])?))
            .domain_name("bloom-server");
        ep.tls_config(tls)?.connect().await?
    } else {
        ep.connect().await?
    };
    let tok: tonic::metadata::MetadataValue<_> =
        format!("Bearer {}", std::fs::read_to_string(&a[3])?.trim()).parse()?;
    let mut c = BloomFsClient::with_interceptor(ch, move |mut r: tonic::Request<()>| {
        r.metadata_mut().insert("authorization", tok.clone());
        Ok(r)
    });
    let ctx = Some(pb::Ctx {
        volume: a[4].clone(),
        session_id: String::new(),
        caller: Some(pb::Caller {
            uid: 0,
            gid: 0,
            groups: vec![],
        }),
    });
    match a[5].as_str() {
        "list" => {
            let r = c.list_branches(pb::ListBranchesReq { ctx }).await?.into_inner();
            println!("{:<24} {:<10} {}", "BRANCH", "BASE", "STATE");
            for b in &r.branches {
                println!(
                    "{:<24} {:<10} {}",
                    b.name,
                    if b.base_commit.is_empty() { "-" } else { &b.base_commit },
                    b.state
                );
            }
        }
        "branch" => {
            let r = c
                .create_branch(pb::CreateBranchReq {
                    ctx,
                    from_ref: a[6].clone(),
                    name: a[7].clone(),
                })
                .await?
                .into_inner();
            println!(
                "branch {} created from {}",
                r.branch.map_or_else(|| a[7].clone(), |b| b.name),
                a[6]
            );
        }
        "commit" => {
            let r = c
                .commit(pb::CommitReq {
                    ctx,
                    branch: a[6].clone(),
                    message: a[7].clone(),
                })
                .await?
                .into_inner();
            println!("committed {} as {}", a[6], r.commit_id);
        }
        "diff" => {
            let r = c
                .diff(pb::DiffReq {
                    ctx,
                    ref_a: a[6].clone(),
                    ref_b: a[7].clone(),
                    limit: a.get(8).and_then(|x| x.parse().ok()).unwrap_or(0),
                    cursor: a.get(9).cloned().unwrap_or_default(),
                })
                .await?
                .into_inner();
            for ch in &r.changes {
                let path = match pb::ChangeKind::try_from(ch.kind).unwrap_or(pb::ChangeKind::Modified) {
                    pb::ChangeKind::Added => format!("A  {}", ch.path),
                    pb::ChangeKind::Modified => format!("M  {}", ch.path),
                    pb::ChangeKind::Deleted => format!("D  {}", ch.path),
                    pb::ChangeKind::Renamed => format!("R  {} -> {}", ch.old_path, ch.path),
                    pb::ChangeKind::Xattr => format!("X  {}", ch.path),
                };
                if ch.xattr_names.is_empty() {
                    println!("{path}");
                } else {
                    println!("{path}   (xattrs: {})", ch.xattr_names.join(", "));
                }
            }
            println!(
                "{} change(s) between {} and {}",
                r.total.max(r.changes.len() as u64),
                a[6],
                a[7]
            );
            if !r.next_cursor.is_empty() {
                println!(
                    "more: bloom ... diff {} {} {} {}",
                    a[6],
                    a[7],
                    a.get(8).map_or("1000", String::as_str),
                    r.next_cursor
                );
            }
        }
        "merge" => {
            let union = a.iter().skip(8).any(|x| x == "--lines=union");
            let lines = union || a.iter().skip(8).any(|x| x == "--lines");
            // a merge refused as BUSY (Unavailable + x-retryable: the source or target is being merged by another merge, nothing was done) is retried with a bounded backoff
            // (BLOOM_MERGE_RETRIES attempts, default 20, old name BLOOMD_MERGE_RETRIES; 0.5 s doubling to 5 s). An unknown outcome (x-outcome: unknown) is never retried blindly.
            let req = pb::MergeReq {
                ctx,
                source: a[6].clone(),
                target: a[7].clone(),
                strategy: "fail".into(),
                lines,
                lines_mode: if union { 2 } else { 0 },
            };
            let max: u32 = merge_retries().map_err(|e| e.to_string())?;
            let (mut attempt, mut delay) = (0u32, std::time::Duration::from_millis(500));
            loop {
                match c.merge(req.clone()).await {
                    Ok(r) => {
                        let r = r.into_inner();
                        merge_print(&r, &a[6], &a[7]);
                        if attempt > 0 {
                            eprintln!("merge applied after {attempt} busy retries");
                        }
                        if r.applied && lines && r.lines_merged > 0 {
                            if r.lines_union > 0 {
                                eprintln!(
                                    "bloom: {} file(s) merged line by line (both sides had edited them; in {} of them both sides inserted at the same place, see below)",
                                    r.lines_merged, r.lines_union
                                );
                            } else {
                                eprintln!(
                                    "bloom: {} file(s) merged line by line (both sides had edited them, no overlap)",
                                    r.lines_merged
                                );
                            }
                        }
                        if r.applied && r.lines_union > 0 {
                            eprintln!(
                                "bloom: UNION rule used in {} file(s): both sides inserted at the same place and BOTH insertions were kept (target first, then source); review them and run your tests",
                                r.lines_union
                            );
                        }
                        let hunks: Vec<&pb::Conflict> = r
                            .conflicts
                            .iter()
                            .filter(|c| c.reason.starts_with("both modified lines"))
                            .collect();
                        if !hunks.is_empty() {
                            eprintln!(
                                "bloom: {} file(s) have overlapping edits (line ranges in the conflict reasons above); nothing was applied (all-or-nothing)",
                                hunks.len()
                            );
                        }
                        if !r.applied {
                            if let Some(h) = lines_hint(lines, union, &r.conflicts) {
                                eprintln!("{h}");
                            }
                            std::process::exit(2);
                        }
                        break;
                    }
                    Err(st) => {
                        let busy = st.code() == tonic::Code::Unavailable
                            && st.metadata().get("x-retryable").map_or(false, |v| v.as_bytes() == b"1")
                            && st
                                .metadata()
                                .get("x-outcome")
                                .map_or(true, |v| v.as_bytes() != b"unknown");
                        if busy && attempt + 1 < max {
                            attempt += 1;
                            eprintln!(
                                "merge busy (another merge in progress), retry {attempt}/{max} in {:.1} s",
                                delay.as_secs_f64()
                            );
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(std::time::Duration::from_secs(5));
                            continue;
                        }
                        if st.code() == tonic::Code::InvalidArgument {
                            eprintln!(
                                "bloom: hint: a tag cannot be a merge source or target: create a branch from it (bloom ... branch TAG NAME) and merge that branch"
                            );
                        }
                        fail(&st);
                    }
                }
            }
        }
        "tag" => {
            // MESSAGE, --flush DIR and --strict in any order after NAME (validated in amain: two messages or an unknown option never get here)
            let (msg, flush_dir, strict) = tag_args(&a[8..]).map_err(|e| e.to_string())?;
            let msg = msg.unwrap_or_default();
            tag_preflight(&a[4], &a[6], flush_dir.as_deref(), strict);
            let t = c
                .create_tag(pb::CreateTagReq {
                    ctx,
                    r#ref: a[6].clone(),
                    name: a[7].clone(),
                    message: msg,
                })
                .await
                .map_err(|st| tag_fail(&st, &a[6], &a[7]))?
                .into_inner();
            println!(
                "tag {} -> {} ({}) \"{}\"",
                t.name,
                t.commit_id,
                iso(t.time_ns),
                t.message
            );
        }
        "s3probe" => include!("../s3probe_body.rs"),
        "tags" => {
            let r = c
                .list_tags(pb::ListTagsReq { ctx })
                .await
                .map_err(|st| tag_fail(&st, "", ""))?
                .into_inner();
            if a.iter().any(|x| x == "--json") {
                let rows: Vec<String> = r
                    .tags
                    .iter()
                    .map(|t| {
                        format!(
                            "{{\"name\":{},\"commit\":{},\"time\":{},\"message\":{}}}",
                            jstr(&t.name),
                            jstr(&t.commit_id),
                            jstr(&iso(t.time_ns)),
                            jstr(&t.message)
                        )
                    })
                    .collect();
                println!("[{}]", rows.join(","));
            } else {
                println!("{:<24} {:<10} {:<21} {}", "NAME", "COMMIT", "TIME", "MESSAGE");
                for t in &r.tags {
                    println!(
                        "{:<24} {:<10} {:<21} {}",
                        t.name,
                        t.commit_id,
                        iso(t.time_ns),
                        t.message
                    );
                }
            }
        }
        "untag" => {
            c.delete_tag(pb::DeleteTagReq {
                ctx,
                name: a[6].clone(),
                force: true,
            })
            .await
            .map_err(|st| tag_fail(&st, &a[6], &a[6]))?;
            println!(
                "tag {} deleted (a tag with this name can be created again and may point elsewhere)",
                a[6]
            );
        }
        "resolve" => {
            let r = c
                .resolve_ref(pb::ResolveRefReq {
                    ctx,
                    r#ref: a[6].clone(),
                })
                .await
                .map_err(|st| tag_fail(&st, &a[6], &a[6]))?
                .into_inner();
            println!(
                "{} {} -> commit {} session {}{}",
                r.kind,
                a[6],
                if r.commit_id.is_empty() { "-" } else { &r.commit_id },
                r.session_id,
                if r.kind == "branch" {
                    " (a moving ref)"
                } else {
                    " (read-only, never changes)"
                }
            );
        }
        "delete-branch" => {
            let force = a.iter().skip(7).any(|x| x == "--force");
            c.delete_branch(pb::DeleteBranchReq {
                ctx,
                branch: a[6].clone(),
                force,
            })
            .await
            .map_err(|st| bgc_fail(&st, &a[6], false, force))?;
            println!(
                "branch {} deleted (soft: hidden now, recoverable with 'undelete-branch {}' until the grace window ends; the name stays reserved until the GC removed it)",
                a[6], a[6]
            );
        }
        "undelete-branch" => {
            c.undelete_branch(pb::UndeleteBranchReq {
                ctx,
                branch: a[6].clone(),
            })
            .await
            .map_err(|st| bgc_fail(&st, &a[6], true, false))?;
            println!("branch {} is back", a[6]);
        }
        "gc-status" => {
            let r = c
                .gc_status(pb::GcStatusReq { ctx })
                .await
                .map_err(|st| bgc_fail(&st, "", false, false))?
                .into_inner();
            if a.iter().skip(6).any(|x| x == "--json") {
                let rows: Vec<String> = r.dead_branches.iter().map(|d| format!("{{\"name\":{},\"head_layer\":{},\"base_commit\":{},\"deleted\":{},\"grace_remaining_s\":{}}}", jstr(&d.name), jstr(&d.head_layer), jstr(&d.base_commit), jstr(&iso(d.deleted_at_ns)), d.grace_remaining_s)).collect();
                println!(
                    "{{\"branch_gc_enabled\":{},\"dead_branches\":[{}],\"layers\":{{\"total\":{},\"live\":{},\"dead\":{},\"pending_sweep\":{}}},\"commits\":{{\"total\":{},\"live\":{}}}}}",
                    r.branch_gc_enabled,
                    rows.join(","),
                    r.layers_total,
                    r.layers_live,
                    r.layers_dead,
                    r.dead_layers_pending,
                    r.commits_total,
                    r.commits_live
                );
            } else {
                if !r.branch_gc_enabled {
                    println!(
                        "branch GC is OFF on this server (BLOOMD_BRANCH_GC=1 turns it on): deleting branches is not possible"
                    );
                }
                println!(
                    "{:<24} {:<12} {:<21} {}",
                    "DELETED BRANCH", "HEAD LAYER", "DELETED", "GRACE LEFT"
                );
                for d in &r.dead_branches {
                    println!(
                        "{:<24} {:<12} {:<21} {}",
                        d.name,
                        d.head_layer,
                        iso(d.deleted_at_ns),
                        if d.grace_remaining_s <= 0 {
                            "over: collectable".to_string()
                        } else {
                            grace_words(d.grace_remaining_s)
                        }
                    );
                }
                println!("dead branches pending: {}", r.dead_branches.len());
                println!(
                    "layers: {} total, {} live, {} dead (collectable once seen dead twice), {} already killed and being swept",
                    r.layers_total, r.layers_live, r.layers_dead, r.dead_layers_pending
                );
                println!("commits: {} total, {} live", r.commits_total, r.commits_live);
                if !r.dead_branches.is_empty() {
                    println!(
                        "hint: a name stays reserved (create answers 'exists') until the GC removed it; undelete-branch NAME brings a branch back while grace is left"
                    );
                }
            }
        }
        "volumes" => {
            let r = c.list_volumes(pb::ListVolumesReq {}).await?.into_inner();
            if a.iter().skip(6).any(|x| x == "--json") {
                let rows: Vec<String> = r.volumes.iter().map(|v| format!("{{\"volume\":{},\"stored_bytes\":{},\"records\":{},\"quota_bytes\":{},\"generation\":{},\"error\":{}}}", jstr(&v.volume), v.stored_bytes, v.records, v.quota_bytes, v.generation, jstr(&v.error))).collect();
                println!("[{}]", rows.join(","));
            } else {
                println!(
                    "{:<32} {:>12} {:>10} {:>12} {:>4}",
                    "VOLUME", "STORED", "RECORDS", "QUOTA", "GEN"
                );
                for v in &r.volumes {
                    let quota = if v.quota_bytes == 0 {
                        "-".to_string()
                    } else {
                        human(v.quota_bytes as i64)
                    };
                    println!(
                        "{:<32} {:>12} {:>10} {:>12} {:>4}{}",
                        v.volume,
                        human(v.stored_bytes),
                        if v.records < 0 {
                            "?".into()
                        } else {
                            v.records.to_string()
                        },
                        quota,
                        v.generation,
                        if v.error.is_empty() {
                            String::new()
                        } else {
                            format!("  ({})", v.error)
                        }
                    );
                }
                println!(
                    "{} volume(s), {} stored in records (object-store bytes: bloom ... VOLUME quota)",
                    r.volumes.len(),
                    human(r.volumes.iter().map(|v| v.stored_bytes.max(0)).sum())
                );
            }
        }
        "quota" => {
            let json = a.iter().skip(6).any(|x| x == "--json");
            let q = if a.get(6).map(String::as_str) == Some("set") {
                let limit = a.get(7).and_then(|x| parse_size(x)).unwrap_or(0);
                c.set_quota(pb::SetQuotaReq {
                    volume: a[4].clone(),
                    limit_bytes: limit,
                })
                .await?
                .into_inner()
            } else {
                c.get_quota(pb::GetQuotaReq { volume: a[4].clone() })
                    .await?
                    .into_inner()
            };
            quota_print(&q, json);
        }
        "delete-volume" => {
            let r = c
                .delete_volume(pb::DeleteVolumeReq { volume: a[4].clone() })
                .await?
                .into_inner();
            if r.rows_deleted {
                println!(
                    "volume {} deleted: {} of records, {} object(s) removed from the object store",
                    a[4],
                    human(r.stored_bytes),
                    r.objects_deleted
                );
            } else {
                println!(
                    "volume {} was already deleted; {} leftover object(s) removed from the object store",
                    a[4], r.objects_deleted
                );
            }
            if r.objects_failed > 0 {
                eprintln!(
                    "bloom: {} object(s) could not be deleted: run the same command again to finish",
                    r.objects_failed
                );
                std::process::exit(1);
            }
        }
        x => return Err(format!("unknown command {x}").into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn c(path: &str, reason: &str) -> pb::Conflict {
        pb::Conflict {
            path: path.into(),
            reason: reason.into(),
        }
    }
    fn h(args: &[&str]) -> Option<(i32, String)> {
        help_text(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    }
    #[test]
    fn help_overview_lists_every_command_by_group() {
        let (rc, o) = h(&["help"]).unwrap();
        assert_eq!(rc, 0);
        for c in CMDS {
            assert!(o.contains(&format!("  {:<16} {}", c.name, c.summary)), "{}", c.name);
            assert!(GROUPS.contains(&c.group), "{}", c.name);
        }
        assert!(
            o.contains("BLOOM_URL")
                && o.contains("~/.config/bloom/config")
                && o.contains("bloom URL CA TOKEN-FILE")
                && o.contains("bloom help COMMAND"),
            "{o}"
        );
        for args in [&["--help"][..], &["-h"], &["demo", "--help"]] {
            assert_eq!(h(args), Some((0, o.clone())), "{args:?}");
        }
        assert_eq!(h(&[]).unwrap().0, 64, "no arguments at all stays a usage error");
    }
    #[test]
    fn help_of_one_command_in_every_spelling() {
        let want = command_help(cmd_named("merge").unwrap());
        assert!(
            want.starts_with("usage: bloom VOLUME merge SOURCE TARGET [--lines[=union]]\n"),
            "{want}"
        );
        for args in [
            &["help", "merge"][..],
            &["merge", "--help"],
            &["demo", "merge", "--help"],
            &["demo", "merge", "-h"],
            &["demo", "merge", "a", "b", "--help"],
            &["http://h:1", "-", "tok", "demo", "merge", "--help"],
        ] {
            assert_eq!(h(args), Some((0, want.clone())), "{args:?}");
        }
        assert_eq!(
            h(&["umount", "--help"]),
            Some((0, command_help(cmd_named("umount").unwrap())))
        );
        assert_eq!(h(&["volumes", "--help"]).unwrap().0, 0);
    }
    #[test]
    fn help_is_not_a_volume_and_unknown_commands_are_usage_errors() {
        let (rc, e) = h(&["help", "frobnicate"]).unwrap();
        assert_eq!(rc, 64);
        assert!(
            e.contains("unknown command 'frobnicate'") && e.contains("bloom help"),
            "{e}"
        );
        assert_eq!(h(&["demo", "frobnicate", "--help"]).unwrap().0, 64);
        for args in [
            &["demo", "merge", "a", "b"][..],
            &["demo", "list"],
            &["volumes"],
            &["config"],
            &["http://h:1", "-", "tok", "help", "list"],
            &["http://h:1", "-", "tok"],
        ] {
            assert_eq!(h(args), None, "{args:?} is a command, not a help request");
        }
    }
    #[test]
    fn every_command_has_a_complete_help() {
        for c in CMDS {
            let t = command_help(c);
            assert!(
                c.synopsis.starts_with("bloom ") && t.contains("Exit codes: 0 ") && t.contains("Example:\n  bloom "),
                "{}",
                c.name
            );
        }
        let mut names: Vec<&str> = CMDS.iter().map(|c| c.name).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), CMDS.len(), "one entry per command");
    }
    #[test]
    fn client_config_file_keys_paths_and_errors() {
        let dir = std::path::Path::new("/etc/bloom");
        let c = parse_conf(
            "# comment\nurl = https://bloom.example.net:8443\nca = \"ca.pem\"\ntoken_file = /abs/token   # trailing\n",
            dir,
            "f",
        )
        .unwrap();
        assert_eq!(c.url.unwrap().0, "https://bloom.example.net:8443");
        assert_eq!(c.ca.unwrap().0, "/etc/bloom/ca.pem", "relative to the config file");
        assert_eq!(c.token_file.unwrap().0, "/abs/token");
        assert!(
            parse_conf("tokenfile = x", dir, "f")
                .unwrap_err()
                .contains("unknown key 'tokenfile'")
        );
        assert!(parse_conf("just words", dir, "f").is_err());
        assert_eq!(parse_conf("ca = -", dir, "f").unwrap().ca.unwrap().0, "-");
    }
    #[test]
    fn sizes_parse_with_binary_suffixes() {
        assert_eq!(parse_size("none"), Some(0));
        assert_eq!(parse_size("0"), Some(0));
        assert_eq!(parse_size("1234"), Some(1234));
        assert_eq!(parse_size("10G"), Some(10 << 30));
        assert_eq!(parse_size("500m"), Some(500 << 20));
        assert_eq!(parse_size("1T"), Some(1 << 40));
        assert_eq!(parse_size("2K"), Some(2048));
        for bad in ["", "G", "-1", "1.5G", "10GB", "lots"] {
            assert_eq!(parse_size(bad), None, "{bad}");
        }
        assert_eq!(human(0), "0 B");
        assert_eq!(human(1536), "1.5 KiB");
        assert_eq!(human(2 << 30), "2.0 GiB");
        assert_eq!(human(-1), "?");
    }
    fn v(x: &[&str]) -> Vec<String> {
        x.iter().map(|s| s.to_string()).collect()
    }
    #[test]
    fn tag_message_may_come_anywhere_after_name() {
        assert_eq!(tag_args(&v(&[])), Ok((None, None, false)));
        assert_eq!(
            tag_args(&v(&["msg", "--flush", "/w", "--strict"])),
            Ok((Some("msg".into()), Some("/w".into()), true))
        );
        assert_eq!(
            tag_args(&v(&["--strict", "msg"])),
            Ok((Some("msg".into()), None, true)),
            "after --strict"
        );
        assert_eq!(
            tag_args(&v(&["--flush", "/w", "first release"])),
            Ok((Some("first release".into()), Some("/w".into()), false)),
            "after --flush DIR: DIR is not the message"
        );
        assert!(tag_args(&v(&["two", "words"])).unwrap_err().contains("two messages"));
        assert!(
            tag_args(&v(&["--force"]))
                .unwrap_err()
                .contains("unknown option '--force'")
        );
        assert!(
            tag_args(&v(&["--flush"]))
                .unwrap_err()
                .contains("--flush needs a directory")
        );
        assert!(tag_args(&v(&["--flush", "--strict"])).is_err());
    }
    #[test]
    fn arguments_a_command_does_not_use_are_usage_errors() {
        for (cmd, ok) in [
            ("list", &[][..]),
            ("tags", &["--json"]),
            ("volumes", &["--json"]),
            ("gc-status", &["--json"]),
            ("branch", &["main", "x"]),
            ("commit", &["main", "a message"]),
            ("resolve", &["v1"]),
            ("undelete-branch", &["x"]),
            ("untag", &["v1", "--force"]),
            ("untag", &["v1"]),
            ("delete-branch", &["x", "--force"]),
            ("delete-volume", &["--yes"]),
            ("delete-volume", &[]),
            ("diff", &["a", "b"]),
            ("diff", &["a", "b", "50", "cur"]),
            ("quota", &[]),
            ("quota", &["--json"]),
            ("quota", &["set", "10G"]),
            ("quota", &["set", "none", "--json"]),
            ("merge", &["a", "b", "--lines=union"]),
            ("tag", &["main", "v1", "--strict", "msg"]),
            ("s3probe", &["--n", "4", "--size", "4m", "--json"]),
        ] {
            assert_eq!(check_args(cmd, &v(ok)), Ok(()), "{cmd} {ok:?}");
        }
        for (cmd, bad, want) in [
            ("list", &["x"][..], "unexpected argument 'x'"),
            ("tags", &["--jsn"], "unknown option '--jsn' (only --json is accepted)"),
            ("branch", &["a", "b", "c"], "unexpected argument 'c'"),
            ("commit", &["main", "two", "words"], "unexpected argument 'words'"),
            ("resolve", &["a", "--json"], "unknown option"),
            ("undelete-branch", &["a", "--force"], "unknown option '--force'"),
            ("untag", &["v1", "--yes"], "only --force"),
            ("delete-volume", &["--force"], "only --yes"),
            ("delete-branch", &["x", "--forse"], "only --force"),
            ("diff", &["a", "b", "ten"], "LIMIT must be a number"),
            ("diff", &["a", "b", "-5"], "LIMIT"),
            ("diff", &["a", "b", "5", "c", "d"], "unexpected argument 'd'"),
            ("quota", &["--json", "x"], "unexpected"),
            ("quota", &["set", "lots"], "expected a size"),
            ("merge", &["a", "b", "--line"], "unknown argument '--line'"),
            ("tag", &["main", "--strict", "v1"], "where the REF or the tag NAME"),
            ("tag", &["main", "v1", "a", "b"], "two messages"),
            ("s3probe", &["--x"], "unknown option '--x'"),
        ] {
            let e = check_args(cmd, &v(bad)).unwrap_err();
            assert!(e.contains(want), "{cmd} {bad:?}: {e}");
        }
    }
    #[test]
    fn umount_and_flush_take_one_directory() {
        assert_eq!(
            local_dir_arg("umount", &v(&["--lazy", "/w"]), &["--lazy"]),
            Ok("/w".into()),
            "--lazy before DIR is not the directory"
        );
        assert_eq!(local_dir_arg("flush", &v(&["/w"]), &[]), Ok("/w".into()));
        assert!(
            local_dir_arg("flush", &v(&[]), &[])
                .unwrap_err()
                .contains("missing the mount point")
        );
        assert!(
            local_dir_arg("flush", &v(&["/w", "/x"]), &[])
                .unwrap_err()
                .contains("unexpected argument '/x'")
        );
        assert!(
            local_dir_arg("flush", &v(&["/w", "--lazy"]), &[])
                .unwrap_err()
                .contains("unknown option '--lazy'")
        );
        assert!(
            local_dir_arg("umount", &v(&["/w", "--force"]), &["--lazy"])
                .unwrap_err()
                .contains("unknown option")
        );
    }
    #[test]
    fn s3probe_options_are_checked_before_connecting() {
        let o = s3probe_args(&v(&[])).unwrap();
        assert_eq!(
            (o.n, o.size, o.par, o.reps, o.ab, o.mem, o.json),
            (8, None, 8, 0, 0, 64 << 20, false)
        );
        let o = s3probe_args(&v(&[
            "--size", "4m", "--mem", "1g", "--n", "16", "--par", "32", "--reps", "5", "--ab", "40", "--no-get",
            "--keep", "--json",
        ]))
        .unwrap();
        assert_eq!(
            (o.n, o.size, o.par, o.reps, o.ab, o.mem, o.no_get, o.keep, o.json),
            (16, Some(4 << 20), 32, 5, 40, 1 << 30, true, true, true)
        );
        assert_eq!(s3probe_args(&v(&["--size", "512K"])).unwrap().size, Some(512 << 10));
        assert_eq!(
            s3probe_args(&v(&["--size", "1G", "--n", "1"])).unwrap().size,
            Some(1 << 30)
        );
        for (bad, want) in [
            (&["--n", "x"][..], "not a number"),
            (&["--n", "0"], "at least 1"),
            (&["--size", "4q"], "not a size"),
            (&["--size", "0"], "more than 0"),
            (&["--mem", "none"], "not a size"),
            (&["--par", "0"], "between 1 and 32"),
            (&["--par", "64"], "between 1 and 32"),
            (&["--reps"], "needs a value"),
            (&["--ab", "1.5"], "not a number"),
            (&["--n", "2", "--size", "1g"], "at most 1 GiB"),
            (&["--bogus"], "unknown option"),
        ] {
            let e = s3probe_args(&v(bad)).unwrap_err();
            assert!(e.contains(want), "{bad:?}: {e}");
        }
    }
    #[test]
    fn empty_xdg_config_home_or_home_counts_as_unset() {
        use std::ffi::OsString;
        let s = |x: &str| Some(OsString::from(x));
        assert_eq!(
            conf_path_from(s("/etc/b.conf"), s("/x"), s("/h")),
            Some("/etc/b.conf".into())
        );
        assert_eq!(
            conf_path_from(s(""), s("/x"), s("/h")),
            Some("/x/bloom/config".into()),
            "an empty BLOOM_CONFIG is unset"
        );
        assert_eq!(
            conf_path_from(None, s(""), s("/h")),
            Some("/h/.config/bloom/config".into()),
            "an empty XDG_CONFIG_HOME falls back to HOME"
        );
        assert_eq!(conf_path_from(None, None, s("")), None, "an empty HOME is no home");
        assert_eq!(conf_path_from(None, s(""), s("")), None);
        let d = std::path::Path::new("/etc/bloom");
        assert_eq!(conf_value_path_with("~/tok", d, s("/h")), "/h/tok");
        assert_eq!(
            conf_value_path_with("~/tok", d, s("")),
            "/etc/bloom/~/tok",
            "an empty HOME does not make ~/ the root"
        );
    }
    #[test]
    fn quota_never_shows_two_different_sizes_as_the_same_text() {
        assert_eq!(human_pair(10 << 30, 9 << 30), ("10.0 GiB".into(), "9.0 GiB".into()));
        assert_eq!(
            human_pair(1 << 30, (1 << 30) - (1 << 20)),
            ("1.0 GiB".into(), "1023.0 MiB".into())
        );
        let (l, r) = human_pair(10 << 30, (10 << 30) - 4 * (1 << 20));
        assert_ne!(l, r, "10 GiB vs 10 GiB - 4 MiB");
        assert!(l.starts_with("10.00") && r.starts_with("9.99"), "{l} {r}");
        let (l, r) = human_pair((1 << 30) + 1, 1 << 30);
        assert_eq!(
            (l.as_str(), r.as_str()),
            ("1073741825 B", "1073741824 B"),
            "exact bytes as the last resort"
        );
        assert_eq!(
            human_pair(5 << 20, 5 << 20),
            ("5.0 MiB".into(), "5.0 MiB".into()),
            "equal values stay equal"
        );
    }
    #[test]
    fn delete_refusals_protected_versus_unmerged() {
        let st = |msg: &str, reason: Option<&str>| {
            let mut s = tonic::Status::permission_denied(msg.to_string());
            s.metadata_mut().insert("x-errno", "1".parse().unwrap());
            if let Some(r) = reason {
                s.metadata_mut().insert("x-reason", r.parse().unwrap());
            }
            s
        };
        assert!(
            delete_refusal_is_protected(&st("errno 1", Some("protected")), "dev", false),
            "the server says so"
        );
        assert!(delete_refusal_is_protected(
            &st("protected branch: default branch", None),
            "dev",
            false
        ));
        assert!(delete_refusal_is_protected(&st("errno 1", None), "main", false));
        assert!(
            delete_refusal_is_protected(&st("errno 1", None), "dev", true),
            "refused despite --force: cannot be unmerged work"
        );
        assert!(
            !delete_refusal_is_protected(&st("errno 1", None), "dev", false),
            "today's server: unmerged work"
        );
        assert!(!delete_refusal_is_protected(
            &st("errno 1", Some("unmerged")),
            "dev",
            true
        ));
    }
    #[test]
    fn merge_retries_must_be_a_number() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
        };
        assert_eq!(merge_retries_from(env(&[])), Ok(20));
        assert_eq!(
            merge_retries_from(env(&[("BLOOM_MERGE_RETRIES", "")])),
            Ok(20),
            "empty = unset"
        );
        assert_eq!(
            merge_retries_from(env(&[("BLOOM_MERGE_RETRIES", "3"), ("BLOOMD_MERGE_RETRIES", "abc")])),
            Ok(3),
            "the new name wins"
        );
        assert_eq!(merge_retries_from(env(&[("BLOOMD_MERGE_RETRIES", "7")])), Ok(7));
        for (k, v) in [
            ("BLOOM_MERGE_RETRIES", "abc"),
            ("BLOOMD_MERGE_RETRIES", "-1"),
            ("BLOOM_MERGE_RETRIES", "2.5"),
        ] {
            let e = merge_retries_from(|n: &str| (n == k).then(|| v.to_string())).unwrap_err();
            assert!(e.contains(&format!("{k}='{v}'")) && e.contains("not a number"), "{e}");
        }
    }
    #[test]
    fn unknown_volume_is_notfound_no_such_volume() {
        assert!(bloom_fs::is_no_such_volume(&tonic::Status::not_found("no such volume")));
        assert!(
            !bloom_fs::is_no_such_volume(&tonic::Status::not_found("errno 2")),
            "an unknown branch or tag stays itself"
        );
        assert!(!bloom_fs::is_no_such_volume(&tonic::Status::permission_denied(
            "no such volume"
        )));
    }
    #[test]
    fn hint_for_text_conflicts_without_lines() {
        assert!(
            lines_hint(false, false, &[c("/README.md", "both modified")])
                .unwrap()
                .contains("--lines")
        );
    }
    #[test]
    fn no_hint_when_lines_was_given() {
        assert!(lines_hint(true, false, &[c("/README.md", "both modified")]).is_none());
    }
    #[test]
    fn no_hint_for_binary_paths_or_other_reasons() {
        assert!(
            lines_hint(
                false,
                false,
                &[
                    c("/logo.PNG", "both modified"),
                    c("/x.zip", "both changed"),
                    c("/y.so", "delete vs modify"),
                    c("/b.txt", "rename vs rename"),
                    c("/c.txt", "both created"),
                    c("/d.txt", "both changed mode"),
                    c("/e.txt", "delete vs modify xattr user.k")
                ]
            )
            .is_none()
        );
    }
    #[test]
    fn hint_counts_only_the_text_conflicts() {
        let h = lines_hint(
            false,
            false,
            &[
                c("/a.py", "both modified"),
                c("/x.zip", "both modified"),
                c("/b/c.md", "both modified"),
            ],
        )
        .unwrap();
        assert!(h.contains("2 conflicting path(s)"), "{h}");
    }
    #[test]
    fn hint_for_files_replaced_by_save_and_rename() {
        // both sides replaced the file ("both changed"), or one replaced it and the other edited it in place ("delete vs modify"): the server line-merges both with --lines
        let h = lines_hint(
            false,
            false,
            &[
                c("/src/app.py", "both changed"),
                c("/notes.txt", "delete vs modify"),
                c("/README.md", "both modified"),
                c("/img.png", "both changed"),
            ],
        )
        .unwrap();
        assert!(
            h.contains("3 conflicting path(s)") && h.contains("--lines") && h.contains("save-and-rename"),
            "{h}"
        );
        assert!(
            lines_hint(true, false, &[c("/src/app.py", "both changed")]).is_none(),
            "--lines was given: no --lines hint"
        );
    }
    #[test]
    fn same_point_hint_with_plain_lines_only() {
        let k = [c(
            "/CHANGELOG.md",
            "both modified lines: base 31(none) / ours 31 / theirs 31",
        )];
        assert!(lines_hint(true, false, &k).unwrap().contains("--lines=union"));
        assert!(lines_hint(true, true, &k).is_none(), "no hint when union was asked");
        assert!(
            lines_hint(
                true,
                false,
                &[c("/a", "both modified lines: base 12 / ours 12 / theirs 12")]
            )
            .is_none(),
            "a real overlap gets no union hint"
        );
    }
}
