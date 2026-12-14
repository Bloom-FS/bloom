# The `bloom` command line

`bloom` is the one program a user needs: it mounts a volume as an ordinary directory (through FUSE), and it runs every other user command: branches, commits, merges, tags, volumes and quota. It talks to `bloom-server` over gRPC. It runs on Linux.

This page describes every command, with real output. How the mount behaves (caching, durability, its options and tuning variables) is in [CLIENT.md](CLIENT.md).

- [Install](#install)
- [Choosing the server](#choosing-the-server)
- [Getting help](#getting-help)
- [Names, references and output](#names-references-and-output)
- Commands: [Mounting](#mounting) · [Branches and commits](#branches-and-commits) · [Tags](#tags) · [Volumes and quota](#volumes-and-quota) · [Configuration and diagnostics](#configuration-and-diagnostics)
- [Exit codes](#exit-codes)
- [Environment variables](#environment-variables)

## Install

```sh
cd client && cargo build --release --locked -p bloom-fs --bin bloom     # -> client/target/release/bloom
```

Building needs Rust and `protoc`. This build links to the system's C library; for one binary that runs on any Linux host, see "Static client" in [OPERATIONS.md](OPERATIONS.md#static-client). Put `bloom` somewhere on your `PATH`.

Mounting needs `/dev/fuse`, and `fusermount3` (or `fusermount`) for a user who is not root.

## Choosing the server

Most commands need three things: the server's URL, its CA certificate (for `https` only) and a token file. `bloom` takes them from, in this order:

1. **Environment variables**: `BLOOM_URL`, `BLOOM_CA`, `BLOOM_TOKEN_FILE`.
2. **A config file**: `$BLOOM_CONFIG` if set, else `$XDG_CONFIG_HOME/bloom/config`, else `~/.config/bloom/config` (a variable set to the empty string counts as unset).

The environment wins key by key: `BLOOM_URL` overrides the file's `url` but keeps its `token_file`. With both settings in place, a command is just `bloom VOLUME COMMAND [ARGS]`:

```sh
export BLOOM_URL=http://127.0.0.1:38711 BLOOM_TOKEN_FILE=~/.config/bloom/token
bloom demo list
```

### The config file

```ini
# my bloom server
url = "http://127.0.0.1:38711"
token_file = ~/.config/bloom/token
# ca = ca.pem            # https only
```

- One `key = value` per line. The keys are `url`, `ca` and `token_file`; any other key is an error (exit 64) that names the file and the line.
- `#` starts a comment. Quotes around a value are optional.
- In `ca` and `token_file`, `~/` is your home directory, and a relative path is relative to the directory of the config file.

### `bloom config`: what is used

`bloom config` prints the config file it read and each value with its source in brackets. It connects to nothing. See [config](#config).

### The long form: no settings needed

The server can also be given in front of any volume command, which needs neither the environment nor a config file:

```
bloom URL CA TOKEN-FILE VOLUME COMMAND [ARGS]
bloom URL CA TOKEN-FILE volumes [--json]
```

```
$ bloom http://127.0.0.1:38711 - ~/.config/bloom/token demo list
BRANCH                   BASE       STATE
docs-work                c29        open
experiment               c36        open
feature                  c20        open
hotfix                   c24        open
main                     c35        open
```

For an `http://` URL the CA argument is not used; write `-`.

### https

An `https://` URL needs the server's CA certificate (a PEM file): `BLOOM_CA`, `ca =` in the config file, or the CA argument of the long form. The server certificate must be issued for the name `bloom-server`, whatever host name or address the URL uses; `bloom-server init` creates such a certificate and the `ca.pem` to give to users (see [OPERATIONS.md](OPERATIONS.md#production-setup)). `http://` is plaintext and only meant for a server on the same machine or a trusted network.

## Getting help

```
bloom help                    every command, by group, and how the server is chosen
bloom help COMMAND            the details of one command
bloom COMMAND --help          the same (also -h, and bloom VOLUME COMMAND --help)
```

Help needs no server and no config file, and exits 0. `bloom` alone prints the overview on stderr and exits 64; an unknown command exits 64:

```
$ bloom help merge
usage: bloom VOLUME merge SOURCE TARGET [--lines[=union]]
merge one branch into another (three-way, all or nothing)

Applies to TARGET every change made on SOURCE since their common base. All or nothing: when a
path was changed on both sides, nothing is applied and the conflicts are listed (path: reason) on
...
$ bloom demo frobnicate
bloom: unknown command 'frobnicate' (bloom help lists the commands)
```

In the short form, `help` as the first word always asks for help; it is never read as a volume name. To reach a volume really called `help`, use the long form: `bloom URL CA TOKEN-FILE help list`.

## Names, references and output

- **Volume**: a separate file system on the server, with its own branches. **The first command that writes to a volume that does not exist yet creates it** (a `mount`, `branch` or `commit`), when your token may create volumes (`bloom scratch mount ~/scratch` creates `scratch`), so check the spelling. Only a command that writes creates it (a writable `mount`, with or without `--work` or `--opt`, `branch`, `commit`, `tag` on a branch, `s3probe`). A command that only reads, such as `list`, `tags`, `resolve`, `diff`, `gc-status` or `quota`, and the commands that never create one (`merge`, `delete-branch`, `undelete-branch`, `untag`, `delete-volume`, the mount of a tag or a commit) answer `bloom: no such volume 'NAME'` on stderr and exit 5, like any other unknown name; nothing is created.
- **Branch**: a line of work you can mount and write. `main` always exists. A branch name has 1 to 64 letters, digits, `.`, `_` or `-`, does not start with a dot and is not of the form `c<number>`.
- **Commit**: an immutable state of a branch, named `c<N>` (`c1`, `c32`). The numbers count every commit of the volume, including the ones that `branch`, `merge` and `tag` record on their own, so they are not consecutive for one branch.
- **Tag**: a permanent name for a commit (`v1.0`).
- **REF**: wherever a command accepts a REF, it takes a branch, a tag or a commit `c<N>`. A tag or a commit can be read, mounted (read-only), compared and branched from, but never changed.

Results go to stdout, and only results: every error and diagnostic goes to stderr, so `bloom ... > file` captures exactly the answer. (A merge refused because of conflicts prints its conflict list on stdout: that list is the result of the merge; the hints that follow it go to stderr.) Messages from `bloom` itself start with `bloom:` (or `bloom mount:`, `bloom flush:`, `bloom umount:`, `s3probe:`). When the server refuses a request and the command has no specific message for it, `bloom` prints two lines on stderr: the error, with the meaning of its error number, and the server's detail fields (`x-outcome=not-applied` means nothing was changed):

```
$ bloom demo commit nosuch "x"
Error: NotFound: errno 2 -> not found (no such branch, commit or volume for this token)
trailers: x-errno=2 x-outcome=not-applied
```

In the examples below, `demo` is the volume, `~/work` and `~/exp` are mount points, and the server settings come from the environment.

---

## Mounting

### mount

```
bloom VOLUME mount DIR [--branch REF] [--opt LIST] [--work] [--coherent 1|2|3] [--workers N] [--allow-other] [--foreground]
```

Serves a branch of the volume on the directory `DIR`, which must exist. The mount runs in the background; it is ready when the command returns. Every writable mount of a volume that does not exist yet creates it, whatever the client options (plain, `--work` or `--opt`): its first call to the server provisions the volume, so the root answers at once. A mount of a tag or a commit is read-only and never creates a volume; on an unknown volume it answers `bloom mount: no such volume 'NAME'` (exit 5), and so does a branch other than `main` (a new volume has only `main`).

Files you write are sent to the server in the background: closing a file does not mean it is stored yet. Run [`bloom flush DIR`](#flush) or [`bloom umount DIR`](#umount) before a `commit`, `tag` or `merge` that must include them. The details (when data is sent, what happens on a refusal) are in [CLIENT.md, "Semantics a user must know"](CLIENT.md#semantics-a-user-must-know).

| option | meaning |
|---|---|
| `--branch REF` | what to mount: a branch (default `main`), a tag or a commit `c<N>`. A tag or a commit is mounted **read-only**; a tag is resolved to its commit once, at mount time |
| `--opt LIST` | client options, comma-separated (same as `BLOOM_OPT`). Without it, and when the server has an object store, the mount uses `attr,setattr,write,neg,batch,blocks` (file contents go to the object store); without an object store, the plain defaults. The options are explained in [CLIENT.md](CLIENT.md#mounting-a-block-volume-the-validated-configuration) |
| `--work` | a profile for a private volume used by one writer: long kernel caches. See [CLIENT.md](CLIENT.md#mounting-a-block-volume-the-validated-configuration) |
| `--coherent 1\|2\|3` | less caching, more coherence between several mounts of one volume (same as `BLOOM_COHERENT`). See [CLIENT.md](CLIENT.md#mounting-a-block-volume-the-validated-configuration) |
| `--workers N` | FUSE worker threads (default 4) |
| `--allow-other` | let other local users use the mount; the kernel then checks file modes. Needs `user_allow_other` in `/etc/fuse.conf`, or root. Without it, only you can use the mount |
| `--foreground`, `-f` | stay in the foreground until the directory is unmounted; the exit code then tells whether everything was stored |

Output:

```
$ bloom demo mount ~/work
bloom mount: demo (branch 'main') mounted on /home/you/work

$ bloom demo mount ~/exp --branch experiment
bloom mount: demo (branch 'experiment') mounted on /home/you/exp

$ bloom demo mount ~/v1 --branch v1.0
bloom mount: tag 'v1.0' -> c32 (read-only)
bloom mount: demo (branch 'c32', read-only) mounted on /home/you/v1
$ echo hi > ~/v1/new.txt
bash: /home/you/v1/new.txt: Read-only file system

$ bloom demo mount ~/work --branch nope
bloom mount: unknown branch, commit or tag 'nope' (bloom demo list shows the branches, bloom demo tags the tags)
```

The background mount keeps writing its messages (refusals, undelivered data) to the terminal it was started from, and to its log file `$XDG_RUNTIME_DIR/bloom-<uid>-<hash>.log` (or `/tmp/...`; mode 0600, next to its control socket; the previous mount's log on that directory is kept as `.log.1`): the terminal may be gone when the mount ends. A line about a file that was not stored names it by its path (`bloom: REFUSED /data/big.bin (ino=3) ...`); the mount ends with ONE `bloom: EXIT WITH UNDELIVERED DATA ...` line and exit status 75. With `--foreground` the messages stay on its stderr (no log file); `BLOOM_VERBOSE=1` adds more, and the log's path on the "mounted on" line. What each line means: [CLIENT.md, "What the mount prints"](CLIENT.md#what-the-mount-prints).

Exit codes: 0 mounted (with `--foreground`: ended cleanly), 1 error (`DIR` is not a directory, no server, FUSE not available), 5 unknown `REF` (no branch, tag or commit of that name) or no such volume (a tag, a commit or a branch other than `main` of a volume that does not exist, or a token that may not create it), 64 unknown option, 75 (with `--foreground`) the mount ended with data it could not store.

Server: the default options need an object store on the server and a block volume (`BLOOMD_BLOCK_VOLUMES`); `--opt ...,xattr` needs `BLOOMD_XATTR=1`.

### umount

```
bloom umount DIR [--lazy]
```

Unmounts safely, in three steps: it first asks the mount on `DIR` to send everything it still buffers to the server, then detaches the directory (`fusermount3 -u`, `fusermount -u`, or `umount` as root), then waits until the mount process has ended (at most `BLOOM_UMOUNT_WAIT_S` seconds, default 60). When it returns, the data is on the server: a `commit` or `merge` right after includes it. It needs no server settings.

| option | meaning |
|---|---|
| `--lazy` | detach the directory even while it is in use |

Output: nothing on success.

```
$ bloom umount ~/work
$ bloom umount ~/work                    # while a shell is still inside ~/work
fusermount3: failed to unmount /home/you/work: Device or resource busy
bloom umount: fusermount3 -u /home/you/work failed
```

In the second case the buffered data was still delivered (step 1); leave the directory and run `bloom umount` again.

When something could not be stored, for example because the volume is over its quota:

```
$ bloom umount ~/work
bloom umount: NOT everything could be delivered to the server; exit status 75
bloom umount: what the mount reported (the last 4 of 4 such lines of its log /run/user/1000/bloom-1000-c5ac4e3de4f0e923.log):
  bloom: block commit failed (1 entries, 2097152 B): Disk quota exceeded (os error 122)
  bloom: REFUSED /data/big.bin (ino=3) errno=122 (commit failed): the file is NOT stored; sticky error for getattr/read/open/write/flush/fsync, exit status 75
  bloom: block store: data of 1 file(s) NOT stored: /data/big.bin (ino=3)
  bloom: block store: data of 1 file(s) NOT stored: /data/big.bin (ino=3)
bloom umount: unmounted, but NOT everything was stored on the server (the lines above name the files)
```

The lines come from the mount's log file (see [flush](#flush)); a `--foreground` mount keeps no log, its messages are on its own terminal.

Exit codes: 0 unmounted, 1 the unmount failed, 64 no `DIR`, an extra argument or an unknown option (`--lazy` may come before or after `DIR`), 75 unmounted, but not everything could be stored.

### flush

```
bloom flush DIR
```

Asks the mount on `DIR` to send everything it still buffers to the server (file data not uploaded yet, the write buffer, queued operations), without unmounting. Use it before a `commit`, `tag` or `merge` while the mount stays up. It needs no server settings.

It talks to the mount through a control socket in `$XDG_RUNTIME_DIR` (or `/tmp`), readable only by you: run it as the user who mounted `DIR`, in a session with the same `XDG_RUNTIME_DIR`.

```
$ bloom flush ~/work
bloom flush: /home/you/work flushed

$ bloom flush ~/work                     # nothing mounted there
bloom flush: no bloom mount answers on /run/user/1000/bloom-1000-c5ac4e3de4f0e923.sock (No such file or directory (os error 2))

$ bloom flush ~/work                     # the volume went over its quota
bloom flush: NOT everything could be delivered to the server; exit status 75
bloom flush: what the mount reported (the last 3 of 3 such lines of its log /run/user/1000/bloom-1000-c5ac4e3de4f0e923.log):
  bloom: block commit failed (1 entries, 2097152 B): Disk quota exceeded (os error 122)
  bloom: REFUSED /data/big.bin (ino=3) errno=122 (commit failed): the file is NOT stored; sticky error for getattr/read/open/write/flush/fsync, exit status 75
  bloom: block store: data of 1 file(s) NOT stored: /data/big.bin (ino=3)
```

In the last case, the command quotes the last 20 lines of the mount's log file that say what was not stored (refusals, failed batches, undelivered data), with the file's path in the volume (`ino=N` alone when the mount never saw its name; `ls -i` shows inode numbers), and names the log: a background mount writes all its messages to `$XDG_RUNTIME_DIR/bloom-<uid>-<hash>.log` (or `/tmp/...`, mode 0600, next to the control socket). A mount run with `--foreground` keeps no log: the command then says that the messages are on the mount's own terminal.

Exit codes: 0 everything is stored, 1 no bloom mount answers on `DIR`, 64 no `DIR`, an extra argument or an option, 75 not everything could be stored.

---

## Branches and commits

### list

```
bloom VOLUME list
```

One line per branch: its name, the last commit under its current state (`-` before the first one) and its state (`open`; another value means an operation such as a merge is running on it).

```
$ bloom demo list
BRANCH                   BASE       STATE
experiment               c5         open
main                     c6         open
```

Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments (`list` takes none).

### branch

```
bloom VOLUME branch FROM NAME
```

Creates the branch `NAME` with the content of `FROM`, in constant time whatever the size of the tree. `FROM` is a branch, a tag or a commit `c<N>`. What a mount of `FROM` still buffers is not included: flush it first.

```
$ bloom demo branch main experiment
branch experiment created from main
$ bloom demo branch v1.0 release-1.0
branch release-1.0 created from v1.0

$ bloom demo branch main experiment
Error: AlreadyExists: errno 17 -> already exists
trailers: x-errno=17 x-outcome=not-applied
$ bloom demo branch main .hidden
Error: InvalidArgument: errno 22 -> invalid argument (bad branch name? letters, digits . _ - only, up to 64, not starting with a dot, not like c1/c25)
trailers: x-errno=22 x-outcome=not-applied
```

The name of a deleted branch stays taken until the server has freed it (see [delete-branch](#delete-branch)).

Exit codes: 0 created, 1 error (`NAME` exists, `FROM` unknown, invalid name), 5 no such volume (a token that may not create it), 64 missing or extra arguments.

### commit

```
bloom VOLUME commit BRANCH MESSAGE
```

Freezes the current state of `BRANCH` as an immutable commit and prints its name; the branch goes on from there. Quote the message. What a mount of the branch still buffers is not included: flush or unmount first.

```
$ bloom demo commit main "initial import"
committed main as c1
```

Exit codes: 0 committed, 1 error, 3 too large (commit in smaller steps), 5 no such volume (a token that may not create it), 64 missing or extra arguments (quote the `MESSAGE`: it is one argument).

### diff

```
bloom VOLUME diff A B [LIMIT [CURSOR]]
```

Lists the paths that differ from `A` to `B` (each a branch, a tag or a commit), then the total number of changes:

| mark | meaning |
|---|---|
| `A` | added in `B` |
| `M` | modified |
| `D` | deleted in `B` |
| `R` | renamed: `old -> new` |
| `X` | only extended attributes changed; their names follow |

```
$ bloom demo diff main experiment
M  /README.md
R  /docs/draft.md -> /docs/guide.md
D  /notes.txt
A  /src/util.py
4 change(s) between main and experiment

$ bloom demo diff main noop
X  /README.md   (xattrs: user.reviewed)
1 change(s) between main and noop
```

`LIMIT` cuts the list into pages. The total stays the full count, and a last line `more: bloom ... diff A B LIMIT CURSOR` gives the command for the next page (replace `...` with your volume, or with the server and volume in the long form). Without `LIMIT` the server picks the page size, and the `more:` line shows 1000.

```
$ bloom demo diff main experiment 2
M  /README.md
R  /docs/draft.md -> /docs/guide.md
4 change(s) between main and experiment
more: bloom ... diff main experiment 2 d1.1.f71abe4462a2891b./docs/guide.md
$ bloom demo diff main experiment 2 'd1.1.f71abe4462a2891b./docs/guide.md'
D  /notes.txt
A  /src/util.py
4 change(s) between main and experiment
```

Quote the cursor: it contains the path where the page ended.

Exit codes: 0 ok, 1 error (for example an unknown branch), 5 no such volume, 64 missing or extra arguments, or a `LIMIT` that is not a number.

### merge

```
bloom VOLUME merge SOURCE TARGET [--lines[=union]]
```

Applies to `TARGET` every change made on `SOURCE` since their common base. Both must be branches. It is all or nothing: if a path was changed on both sides in a way it cannot combine, nothing is applied and the conflicts are listed. A merge records a commit on both branches first. What mounts of either branch still buffer is not included: flush or unmount them first.

| option | meaning |
|---|---|
| `--lines` | a text file whose content was edited on both sides is merged line by line when the edits do not overlap |
| `--lines=union` | as `--lines`; in addition, when both sides inserted lines at the same place, keep both (`TARGET`'s lines first, then `SOURCE`'s) |

Anything else after `TARGET` is a usage error (exit 64).

The three possible results:

```
$ bloom demo merge experiment main                 # main had not changed: it now equals experiment
merged experiment into main (fast-forward)

$ bloom demo merge experiment main                 # both had changed, on different paths
merged experiment into main: 2 changed path(s) (commit c9)

$ bloom demo merge noop main                       # nothing new on the source
main is already up to date with noop
```

A conflict (exit 2). When the conflicting paths look like text files changed on both sides (`both modified`; `both changed` or `delete vs modify`, which is what a file replaced by save-and-rename gives), `bloom` suggests `--lines` (see [Merging text files line by line](#merging-text-files-line-by-line---lines) below):

```
$ bloom demo merge feature main
merge of feature into main refused: 1 conflict(s), nothing was applied
  /src/app.py: both modified
bloom: hint: 1 conflicting path(s) look like text files changed on both sides (edited in place or replaced by save-and-rename): retry with --lines to merge non-overlapping edits (all-or-nothing; a real deletion stays a conflict; run your tests afterwards)
```

A tag or a commit cannot be merged: create a branch from it.

```
$ bloom demo merge v1.0 main
bloom: hint: a tag cannot be a merge source or target: create a branch from it (bloom ... branch TAG NAME) and merge that branch
Error: InvalidArgument: errno 22 -> invalid argument (bad branch name? letters, digits . _ - only, up to 64, not starting with a dot, not like c1/c25)
trailers: x-errno=22 x-outcome=not-applied
```

When another merge is running on the same branches, the server answers "busy" and `bloom` retries by itself, waiting 0.5 s and doubling up to 5 s, at most `BLOOM_MERGE_RETRIES` times (default 20; the old name `BLOOMD_MERGE_RETRIES` is still read when `BLOOM_MERGE_RETRIES` is not set; a value that is not a whole number is a usage error, exit 64, before any connection). It prints `merge busy (another merge in progress), retry 1/20 in 0.5 s` for each attempt, and exits 1 if the branch is still busy after the last one.

Exit codes: 0 merged or already up to date, 1 error (also: still busy after the retries), 2 conflicts: nothing was applied, 3 too large (merge in smaller steps), 5 no such volume, 64 bad arguments (also: `BLOOM_MERGE_RETRIES` or `BLOOMD_MERGE_RETRIES` is not a number).

#### Merging text files line by line (`--lines`)

**What a normal merge does.** A merge looks at every path that changed since the fork point: the last state both branches share (their common ancestor). For each path it compares three versions: the one at the fork point, the one on `TARGET` and the one on `SOURCE`.

- Changed on one side only: that side's version is taken.
- Changed on both sides to the same content: taken once.
- Content changed differently on both sides: a conflict, `both modified`.

The merge is all or nothing: one conflict anywhere and nothing at all is merged.

**What `--lines` adds.** For a file whose content was changed on both sides, `--lines` merges the lines of the three versions, as `git merge-file` does. The three versions are called *base* (the fork point), *ours* (`TARGET`) and *theirs* (`SOURCE`). Each side is compared with the base, line by line:

- Edits in parts of the file that do not overlap and do not touch (at least one unchanged line between them) are combined.
- The same change made on both sides is taken once.
- Different changes of the same lines, or of adjacent lines, are a conflict.

Bloom never writes conflict markers (`<<<<<<<`) into a file. If any file conflicts, nothing at all is merged, and the conflict reports the line ranges of each side.

```
$ bloom demo merge feature main --lines
merged feature into main: 1 changed path(s), 1 resolved automatically, 1 merged line by line (commit c22)
bloom: 1 file(s) merged line by line (both sides had edited them, no overlap)
```

**When a file is merged as text.** `--lines` applies only to regular files whose three versions (base, ours, theirs) are all:

- at most 1 MiB;
- free of NUL bytes (a NUL byte means a binary file);
- valid UTF-8;
- written with a single line-ending style: LF or CRLF, never a mix inside one file, and the same style in all three versions;
- close enough to the base: neither side more than 2048 lines away from it (lines inserted plus lines deleted; a changed line counts as one of each).

Otherwise the file is not merged and its conflict says why, as `both modified (not merged as text: REASON)`. The reasons are `larger than 1 MiB`, `contains NUL (binary)`, `not UTF-8`, `mixed line endings`, `line-ending style differs between the versions`, `too many changed lines`, and `ambiguous line alignment (repeated lines)`. The last one means the file repeats the same lines so much that the changes cannot be placed safely. The merge is refused, as for any conflict.

**`--lines=union`.** When both sides only *inserted* lines at the same place, without changing any line of the base, plain `--lines` refuses: there is no right order. The reason shows the place as `base N(none)`. `--lines=union` keeps both insertions there: `TARGET`'s lines first, then `SOURCE`'s. This suits lists where each side adds entries: a changelog, a list of exports, a README list. Any other conflict is still refused. Review the result: the order may not be what you want.

```
$ bloom demo merge docs-work main --lines
merge of docs-work into main refused: 1 conflict(s), nothing was applied
  /README.md: both modified lines: base 4(none) / ours 4 / theirs 4
bloom: 1 file(s) have overlapping edits (line ranges in the conflict reasons above); nothing was applied (all-or-nothing)
bloom: hint: 1 file(s): both sides inserted at the same place: retry with --lines=union to keep both (target's lines first, then the source's; run your tests afterwards)

$ bloom demo merge docs-work main --lines=union
merged docs-work into main: 1 changed path(s), 1 resolved automatically, 1 merged line by line (1 with the union rule) (commit c31)
bloom: 1 file(s) merged line by line (both sides had edited them; in 1 of them both sides inserted at the same place, see below)
bloom: UNION rule used in 1 file(s): both sides inserted at the same place and BOTH insertions were kept (target first, then source); review them and run your tests
```

**Reading a line conflict.** `both modified lines: base A-B / ours C-D / theirs E-F` describes one region where the two sides' edits overlap or touch. `base` gives the lines in the fork-point version, `ours` in `TARGET` and `theirs` in `SOURCE`. Line numbers start at 1 and ranges include both ends; a single number is one line. Several regions are separated by `;` (at most 5 are listed, then `+N more`). `N(none)` is an empty range just before line `N`: that version has no line there. In `base` it means both sides inserted lines at the same place (try `--lines=union`); in `ours` or `theirs` it means that side deleted the lines.

```
$ bloom demo merge hotfix main --lines
merge of hotfix into main refused: 1 conflict(s), nothing was applied
  /src/app.py: both modified lines: base 5 / ours 5 / theirs 5
bloom: 1 file(s) have overlapping edits (line ranges in the conflict reasons above); nothing was applied (all-or-nothing)
```

Here both branches changed line 5 of `/src/app.py` differently. Make the two versions of that line agree (for example: change it on `hotfix` to what `main` has, plus the fix), then merge again.

**Files replaced by save-and-rename.** Some programs do not change a file in place: they write a new file and rename it over the old one (`sed -i`, many editors, some build tools). The path then names a different file than at the fork point, even if only one line changed. The merge handles this case when, at that path, the fork-point version was a regular file and one or both sides replaced it with another regular file. Each of these files must have a single name on every side (no hard links), and the new file must not have existed at the fork point. The merge then decides in this order:

1. Both sides now have the same content: resolved automatically, also without `--lines`. The mode, owner and group must be the same too, and the files at most 16 MiB.
2. `SOURCE` still has the fork-point content: `TARGET`'s file is kept.
3. Otherwise, with `--lines`, the three versions are merged line by line, exactly as for a file edited in place: the same limits apply (each version at most 1 MiB, UTF-8, no NUL byte, one line-ending style, at most 2048 changed lines per side), `--lines=union` works the same, and so do the refusals (`both modified lines: ...`, `both modified (not merged as text: ...)`).

The merged file keeps `TARGET`'s identity: the new file if `TARGET` replaced it, otherwise the original file. Its mode, owner and group are merged against the fork point like any other change: if both sides changed one of them differently, the conflict is `both changed mode` (or `uid`, `gid`). For each of the modification, access and change times, the later of the two sides' values is kept. The link count and the extended attributes come from `TARGET`.

Without `--lines`, the third case is a conflict: `both changed` when both sides replaced the file, `delete vs modify` when one side replaced it and the other edited it in place. `bloom` suggests `--lines` for both on text-looking paths; retry with it:

```
$ bloom demo merge experiment main
merge of experiment into main refused: 1 conflict(s), nothing was applied
  /src/app.py: both changed
bloom: hint: 1 conflicting path(s) look like text files changed on both sides (edited in place or replaced by save-and-rename): retry with --lines to merge non-overlapping edits (all-or-nothing; a real deletion stays a conflict; run your tests afterwards)
```

**What `--lines` does not cover.** These conflicts are decided before any content is compared, so `--lines` leaves them as they are:

| reason | what happened |
|---|---|
| `both created` | both sides created a different file with this name (the same content on both sides is not a conflict) |
| `delete vs modify` | one side deleted the path, the other changed it (a file replaced by save-and-rename is not deleted: see above) |
| `both changed mode`, `uid`, `gid`, `symlink target` | that attribute was changed differently on both sides |
| `both changed xattr NAME`, `delete vs modify xattr NAME` | the same extended attribute differs on both sides |
| `both changed` | the name points to a different file on each side than at the fork point, and it is not a file replaced by save-and-rename as above: a file with more than one name (hard link), a symlink, a special file (device, pipe, socket), a directory, or a change of type (a file that became a directory, for example) |

To avoid these, change such paths on one branch only.

**After a line merge.** A line merge is textual, not semantic: two edits that do not touch can still break each other (a function renamed on one side and called by its old name on the other). Build and run the tests after a merge with `--lines`, and review files merged with the union rule. Exit codes: 0 merged, 2 refused with conflicts (nothing applied), 3 too large (merge in smaller steps).

### delete-branch

```
bloom VOLUME delete-branch NAME [--force]
```

Hides the branch at once. It can be brought back with [`undelete-branch`](#undelete-branch) until its grace window ends (7 days unless the server sets `BLOOMD_BRANCH_GRACE_S`); then the server frees its data. Until then the name stays taken. A protected branch cannot be deleted, with or without `--force` (exit 10): `main`, and any other branch the server reports as protected. A branch being merged into or from is busy (exit 9): try again when the merge is done.

How `bloom` tells "protected" (10) from "unmerged work" (8): today's server answers both with the same refusal (`PermissionDenied`, errno 1). `bloom` refuses `main` itself before any call; a refusal that carries `x-reason: protected` or says "protected", or that comes although `--force` was given (unmerged work is never refused with `--force`), is a protected branch; any other refusal without `--force` is unmerged work.

| option | meaning |
|---|---|
| `--force` | delete even though the branch holds work that no other branch or commit contains |

```
$ bloom demo delete-branch feature
branch feature deleted (soft: hidden now, recoverable with 'undelete-branch feature' until the grace window ends; the name stays reserved until the GC removed it)

$ bloom demo delete-branch hotfix
bloom: branch 'hotfix' holds work that no other branch or commit contains: deleting it needs --force (it stays recoverable with undelete-branch during the grace window) (errno 1)
$ bloom demo delete-branch hotfix --force
branch hotfix deleted (soft: hidden now, recoverable with 'undelete-branch hotfix' until the grace window ends; the name stays reserved until the GC removed it)

$ bloom demo delete-branch main
bloom: refusing to delete 'main': it is a protected branch (main and the default branch cannot be deleted)
$ bloom demo delete-branch nosuch
bloom: unknown branch 'nosuch' (bloom ... list shows the branches)
```

Exit codes: 0 deleted, 1 error (also: branch deletion is off on the server), 5 unknown branch or no such volume, 8 unmerged work: needs `--force`, 9 busy (a merge into or from the branch is running: try again), 10 protected branch (with or without `--force`), 64 bad arguments (only `--force` is accepted after NAME).

Server: needs `BLOOMD_BRANCH_GC=1`. Without it:

```
bloom: this server does not delete branches (branch GC is off: the server needs BLOOMD_BRANCH_GC=1)
```

### undelete-branch

```
bloom VOLUME undelete-branch NAME
```

Brings back a deleted branch, as it was, while its grace window lasts ([`gc-status`](#gc-status) shows the time left).

```
$ bloom demo undelete-branch hotfix
branch hotfix is back
$ bloom demo undelete-branch hotfix
bloom: no deleted branch 'hotfix' to bring back: the grace window is over (the GC removed it), it is already back, or the name never existed (bloom ... gc-status lists the pending ones)
```

Exit codes: 0 back, 1 error (also: branch deletion is off on the server), 4 a branch or tag with this name exists now, 5 nothing to bring back (grace window over, already back, or never existed) or no such volume, 64 bad arguments.

Server: needs `BLOOMD_BRANCH_GC=1`.

### gc-status

```
bloom VOLUME gc-status [--json]
```

Lists the deleted branches with the time left to bring them back, then counts the volume's layers (the stacked pieces a branch is made of) and commits: in use, no longer used, being freed.

```
$ bloom demo gc-status
DELETED BRANCH           HEAD LAYER   DELETED               GRACE LEFT
feature                  28           2026-12-13T01:22:10Z  6d 23h
hotfix                   34           2026-12-13T01:22:10Z  6d 23h
dead branches pending: 2
layers: 50 total, 39 live, 11 dead (collectable once seen dead twice), 0 already killed and being swept
commits: 36 total, 36 live
hint: a name stays reserved (create answers 'exists') until the GC removed it; undelete-branch NAME brings a branch back while grace is left

$ bloom demo gc-status --json
{"branch_gc_enabled":true,"dead_branches":[{"name":"feature","head_layer":"28","base_commit":"c20","deleted":"2026-12-13T01:22:10Z","grace_remaining_s":604799},{"name":"hotfix","head_layer":"34","base_commit":"c24","deleted":"2026-12-13T01:22:10Z","grace_remaining_s":604799}],"layers":{"total":50,"live":39,"dead":11,"pending_sweep":0},"commits":{"total":36,"live":36}}
```

`GRACE LEFT` shows `over: collectable` once the window has ended. Times are UTC. On a server with branch deletion off, the first line says so (`branch GC is OFF on this server (BLOOMD_BRANCH_GC=1 turns it on): deleting branches is not possible`) and the exit code is still 0.

Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments (only `--json`).

---

## Tags

### tag

```
bloom VOLUME tag REF NAME [MESSAGE] [--flush DIR] [--strict]
```

Gives the commit `REF` points to a permanent name. If `REF` is a branch, its current state is committed first and the tag names that commit. A tag never moves; use it wherever a REF is accepted, and mount it read-only with `mount --branch NAME`.

`NAME` has 1 to 64 letters, digits, `.`, `_` or `-`, is not of the form `c<number>`, and is not the name of an existing tag or branch (a deleted branch's name stays taken too). `MESSAGE` may come anywhere after `NAME`, before or after the options (`--flush DIR` takes the word after it as its directory). Quote it: it is one argument. Two free words (an unquoted message), an unknown option or `--flush` without a directory is a usage error (exit 64), checked before any call: nothing is tagged.

| option | meaning |
|---|---|
| `--flush DIR` | flush the mount on `DIR` first (see [flush](#flush)); if that fails, no tag is made |
| `--strict` | refuse (exit 7) instead of warning when this machine has another mount of the same volume and branch that may still buffer data |

What a mount of the branch still buffers is not in the tag. Before tagging, `bloom` looks at the mounts on this machine (only these): it asks each mount of the same volume and branch, other than the one given with `--flush`, how much it still buffers (the `pending` request on the mount's control socket). A mount that answers that it buffers nothing (for example right after `bloom flush DIR`) is skipped. For every other mount it prints a warning, or refuses with `--strict`: a mount that buffers something, and a mount that does not answer (another user's mount, or a mount started by an older `bloom` that does not know the request).

```
$ bloom demo tag main v1.0 "first release"
tag v1.0 -> c32 (2026-12-13T01:21:42Z) "first release"
$ bloom demo tag c1 v0.1
tag v0.1 -> c1 (2026-12-13T01:21:42Z) ""

$ bloom demo tag main v1.2 "with a live mount"
bloom: warning: this host has a mount of demo/main at /home/you/work and it still buffers 1.2 MiB in 3 item(s); what it buffers (file data not yet uploaded, the write buffer, queued operations) is NOT in the tag: run 'bloom flush /home/you/work' first (or pass --flush /home/you/work)
tag v1.2 -> c34 (2026-12-13T01:21:47Z) "with a live mount"

$ bloom demo tag main v1.3 --strict "strict"
bloom: warning: this host has a mount of demo/main at /home/you/work and it still buffers 1.2 MiB in 3 item(s); what it buffers (file data not yet uploaded, the write buffer, queued operations) is NOT in the tag: run 'bloom flush /home/you/work' first (or pass --flush /home/you/work)
bloom: NOT tagging (--strict): 1 local mount(s) of the branch may still buffer data

$ bloom flush ~/work && bloom demo tag main v1.3 --strict "strict"
bloom flush: /home/you/work flushed
tag v1.3 -> c35 (2026-12-13T01:21:47Z) "strict"

$ bloom demo tag main v1.4 --flush ~/work "flushed first"
bloom flush: /home/you/work flushed
tag v1.4 -> c36 (2026-12-13T01:21:48Z) "flushed first"
```

The time is when the tag was made (UTC). The errors:

```
$ bloom demo tag main v1.0 "again"
bloom: tag 'v1.0' already exists or collides with a branch or commit name: tags cannot be moved; use another name (bloom ... tags lists them)
$ bloom demo tag main "bad name" "x"
bloom: invalid tag name 'bad name': use 1-64 letters, digits . _ - and not the form c<number>
$ bloom demo tag nosuchbranch v2.0
bloom: unknown tag, branch or commit 'nosuchbranch' (bloom ... tags lists the tags)
$ bloom demo tag main v1.5 one two
bloom: tag: two messages ('one' and 'two'): quote the MESSAGE as one argument
usage: bloom VOLUME tag REF NAME [MESSAGE] [--flush DIR] [--strict]
(bloom help tag shows the details)
$ bloom demo tag main v1.5 "flushed first" --flush ~/exp
bloom flush: no bloom mount answers on /run/user/1000/bloom-1000-0a76a63e0bc28a11.sock (No such file or directory (os error 2))
bloom: NOT tagging: the flush of /home/you/exp failed (exit 1)
```

Exit codes: 0 tagged, 1 error (also: tags are off on the server), 4 `NAME` exists or is a branch or commit name, 5 unknown `REF` or no such volume, 6 invalid `NAME`, 7 `--strict` and a local mount of the branch that may still buffer data; with `--flush DIR`, the exit code of the failed flush (1 or 75), nothing tagged; 64 bad arguments (two messages, an unknown option, `--flush` without `DIR`).

Server: needs `BLOOMD_TAGS=1`. Without it:

```
bloom: this server has no tags (an older server, or tags are not enabled on it: the server needs BLOOMD_TAGS=1)
```

### tags

```
bloom VOLUME tags [--json]
```

One line per tag: name, commit, time (UTC) and message.

```
$ bloom demo tags
NAME                     COMMIT     TIME                  MESSAGE
v0.1                     c1         2026-12-13T01:21:42Z  
v1.0                     c32        2026-12-13T01:21:42Z  first release

$ bloom demo tags --json
[{"name":"v0.1","commit":"c1","time":"2026-12-13T01:21:42Z","message":""},{"name":"v1.0","commit":"c32","time":"2026-12-13T01:21:42Z","message":"first release"}]
```

On a server with tags off (`BLOOMD_TAGS` unset), `tags` still answers (exit 0): the list is empty, or holds the tags made while tags were on.

Exit codes: 0 ok, 1 error, 5 no such volume, 64 bad arguments (only `--json`).

### untag

```
bloom VOLUME untag NAME --force
```

Deletes a tag; the commit itself stays. `--force` is required because the name can then be created again pointing at another commit, so whoever relies on the name may later get other files.

```
$ bloom demo untag v1.1
bloom: refusing to delete tag 'v1.1': deletion needs --force; a deleted tag can later be re-created pointing elsewhere
$ bloom demo untag v1.1 --force
tag v1.1 deleted (a tag with this name can be created again and may point elsewhere)
$ bloom demo untag v1.1 --force
bloom: unknown tag, branch or commit 'v1.1' (bloom ... tags lists the tags)
```

Exit codes: 0 deleted, 1 error (also: tags are off on the server), 5 unknown tag or no such volume, 8 refused without `--force`, 64 bad arguments (only `--force`).

Server: needs `BLOOMD_TAGS=1`.

### resolve

```
bloom VOLUME resolve REF
```

Prints what `REF` is (`branch`, `tag` or `commit`), the commit it points to, and what a mount of it serves (`session`): the branch itself, or the read-only commit. A branch moves with every write; a tag or a commit never changes.

```
$ bloom demo resolve v1.0
tag v1.0 -> commit c32 session c32 (read-only, never changes)
$ bloom demo resolve main
branch main -> commit c35 session main (a moving ref)
$ bloom demo resolve c1
commit c1 -> commit c1 session c1 (read-only, never changes)
$ bloom demo resolve nothing-here
bloom: unknown tag, branch or commit 'nothing-here' (bloom ... tags lists the tags)
```

For a branch, the commit is its last one (`-` before the first).

Exit codes: 0 ok, 1 error, 5 unknown `REF` or no such volume, 64 bad arguments.

Server: resolving a tag needs `BLOOMD_TAGS=1`; branches and commits resolve on any server.

---

## Volumes and quota

### volumes

```
bloom volumes [--json]
bloom URL CA TOKEN-FILE volumes [--json]
```

One line per volume your token can see: its name, the bytes it stores in the database, the number of records, its quota (`-` for none) and its generation (the version of its record format). The bytes in the object store are shown per volume by [`quota`](#quota).

```
$ bloom volumes
VOLUME                                 STORED    RECORDS        QUOTA  GEN
demo                                 10.8 KiB        302      2.0 GiB    2
vol-1                                    89 B          6      2.0 GiB    2
2 volume(s), 10.9 KiB stored in records (object-store bytes: bloom ... VOLUME quota)

$ bloom volumes --json
[{"volume":"demo","stored_bytes":11104,"records":302,"quota_bytes":2147483648,"generation":2,"error":""},{"volume":"vol-1","stored_bytes":89,"records":6,"quota_bytes":2147483648,"generation":2,"error":""}]
```

A volume the server could not measure shows `?` and its error in parentheses (`error` in JSON).

Exit codes: 0 ok, 1 error, 64 bad arguments (only `--json`).

### quota

```
bloom VOLUME quota [--json]
bloom VOLUME quota set SIZE|none [--json]
```

Shows the quota and what the volume uses: database records plus files in the object store. Writes are refused a little before the quota (by default 8 MiB before, at most one eighth of the quota), so that deleting files still works; the first line says where. `set` changes the quota and prints the result.

`SIZE` is a number of bytes, or a number with `K`, `M`, `G` or `T` (powers of 1024: `10G` is 10 GiB; lower case works too). `none` or `0` removes the quota. Decimals and `GB` are refused (exit 64).

```
$ bloom demo quota
volume demo: quota 2.00 GiB (writes refused past 1.99 GiB, the rest is kept for deletions)
usage 2.9 MiB = 0.1 % (10.8 KiB in 302 records, 2.9 MiB in the object store)

$ bloom demo quota --json
{"volume":"demo","limit_bytes":2147483648,"usage_bytes":3012394,"record_bytes":11104,"external_bytes":3001290,"records":302,"nominal_bytes":2139095040}

$ bloom demo quota set 10G
volume demo: quota 10.00 GiB (writes refused past 9.99 GiB, the rest is kept for deletions)
usage 2.9 MiB = 0.0 % (10.8 KiB in 302 records, 2.9 MiB in the object store)

$ bloom tiny quota set 30M
volume tiny: quota 30.0 MiB (writes refused past 26.2 MiB, the rest is kept for deletions)
usage 19.1 MiB = 72.8 % (37.7 KiB in 677 records, 19.1 MiB in the object store)

$ bloom demo quota set none
volume demo: no quota; usage 2.9 MiB (10.8 KiB in records, 2.9 MiB in the object store)
```

The quota and the point where writes are refused are never shown as the same text when they differ: if one decimal makes them look equal, two or three decimals are shown, else exact bytes. In JSON, `nominal_bytes` is where writes are refused, `usage_bytes` is `record_bytes` plus `external_bytes` (the object store), and `limit_bytes` is 0 when there is no quota. The percentage is relative to `nominal_bytes`. New volumes get the server's default quota (2 GiB unless the server sets another).

When a write goes over the quota, the mount refuses the file and `flush` / `umount` exit 75 (see [flush](#flush)).

`quota` and `quota set` on a volume that does not exist yet do not create it (exit 5); mount it first (or create a branch or a commit in it):

```
$ bloom newvol quota set 1M
bloom: no such volume 'newvol'
```

Exit codes: 0 ok, 1 error (also: `set` refused because the token is not an admin token), 5 no such volume, 64 bad `SIZE` or argument.

Rights: reading the quota needs a token that covers the volume; `quota set` needs an **admin token**: the server's static token, or a signed token minted with `bloom-server token mint ... --admin` for that volume (see [OPERATIONS.md](OPERATIONS.md#tenants-and-volumes)).

### delete-volume

```
bloom VOLUME delete-volume --yes
```

Deletes the volume for good: every branch, commit and tag, and its files in the object store. This cannot be undone, so it needs `--yes`. If some stored files could not be deleted, it exits 1: run the same command again to finish. The server's default volume cannot be deleted.

```
$ bloom demo delete-volume
bloom: refusing to delete volume 'demo': this deletes ALL its branches, commits, tags and stored objects for good; add --yes

$ bloom scratch delete-volume --yes
volume scratch deleted: 9.6 KiB of records, 2 object(s) removed from the object store
$ bloom scratch delete-volume --yes
bloom: no such volume 'scratch'

$ bloom vol-1 delete-volume --yes
Error: FailedPrecondition: the server's default volume cannot be deleted
```

A later command that writes to the same name (a mount, `branch` or `commit`), by a token that may create volumes, starts a new, empty volume; `list` or `quota` answer `no such volume` (exit 5). Deleting a volume again answers `no such volume` (exit 5) once nothing is left of it; when an earlier run left objects in the object store, it removes them and says `volume NAME was already deleted; N leftover object(s) removed from the object store` (exit 0). Other servers on the same database keep their view of the deleted volume until they are restarted.

Exit codes: 0 deleted (also: already deleted, leftover objects removed), 1 error (also: not an admin token, the default volume, or files left: run it again), 5 no such volume (nothing left of it), 8 refused without `--yes`, 64 bad arguments (only `--yes`).

Rights: needs an **admin token** (as for `quota set`).

---

## Configuration and diagnostics

### config

```
bloom config
```

Prints the config file it read (or `(absent)`) and the `url`, `ca` and `token_file` the short form would use, each followed by its source in brackets: an environment variable or the config file. It connects to nothing and never prints the token itself.

With the environment only:

```
$ bloom config
config file: /home/you/.config/bloom/config (absent)
url         http://127.0.0.1:38711   [BLOOM_URL]
ca          (not set)
token_file  /home/you/.config/bloom/token   [BLOOM_TOKEN_FILE]
```

With the config file shown in [Choosing the server](#the-config-file), and no environment:

```
$ bloom config
config file: /home/you/.config/bloom/config
url         http://127.0.0.1:38711   [/home/you/.config/bloom/config]
ca          (not set)
token_file  /home/you/.config/bloom/token   [/home/you/.config/bloom/config]
```

The environment wins key by key:

```
$ BLOOM_URL=http://127.0.0.1:38711 bloom config
config file: /home/you/.config/bloom/config
url         http://127.0.0.1:38711   [BLOOM_URL]
ca          (not set)
token_file  /home/you/.config/bloom/token   [/home/you/.config/bloom/config]
```

Nothing set, or a bad config file:

```
$ bloom config
config file: /home/you/.config/bloom/config (absent)
url         (not set)
ca          (not set)
token_file  (not set)
$ bloom demo list
bloom: no server configured. Either give it on the command line (bloom URL CA TOKEN-FILE VOLUME COMMAND), or set BLOOM_URL and BLOOM_TOKEN_FILE (and BLOOM_CA for https), or write them in /home/you/.config/bloom/config as `url = ...`, `token_file = ...`, `ca = ...`.

$ BLOOM_CONFIG=~/bad.conf bloom config
bloom: /home/you/bad.conf:2: unknown key 'tokenfile' (url, ca, token_file)
```

Exit codes: 0 `url` and `token_file` are set, 1 one of them is missing, 64 the config file is invalid or an argument was given (`config` takes none). (Any short-form command exits 64 when no server is configured or the config file is invalid.)

### s3probe

```
bloom VOLUME s3probe [--n N] [--size BYTES] [--par K] [--no-get] [--keep] [--put-only] [--reps N] [--ab MS] [--mem BYTES] [--json]
```

Checks the server's object store from this machine, the way a mount uses it: it writes a test file `s3probe-<seconds>-<nanoseconds>-<random>` in the root of the volume's `main` branch through the object store, reads it back, compares every byte (sha256 and crc32c), prints throughput and latency, and deletes the file. The name is unique, so two probes (from two machines or two shells) never collide. It only uses the upload and download links the server hands out; it needs no object-store credentials. Since it writes to `main`, the token must be allowed to write the volume. Interrupted with Ctrl-C or SIGTERM, it deletes the test file before it exits (exit 130 or 143; it says so, or asks you to delete the file by hand if the server could not be reached); with `--keep` the file stays. Only a probe killed with SIGKILL (or a crash) leaves its file behind; the next probe removes such leftovers first (also with `--put-only`): regular files in the root named `s3probe-<seconds>-<nanoseconds>-<random>` or `s3probe-<seconds>` (older builds) whose name time and modification time are both more than 10 minutes old, so the file of a probe still running elsewhere is left alone, unless that probe has been running for more than 10 minutes (a file kept with `--keep` goes too once it is that old). It reports `bloom: s3probe: removed N leftover test file(s) of earlier probes` on stderr (nothing when there are none); if this cleanup fails, it warns on stderr and the probe goes on.

| option | meaning |
|---|---|
| `--n N` | number of pieces ("extents") to upload (default 8) |
| `--size BYTES` | size of one piece, in bytes or with a `k`, `m` or `g` suffix (KiB, MiB, GiB). Rounded down to whole chunks and kept within the server's limits (default: the server's preferred size) |
| `--par K` | parallel transfers, 1 to 32 (default 8) |
| `--no-get` | do not read back |
| `--keep` | keep the test file |
| `--put-only` | only upload and let the server confirm the pieces exist; creates no file |
| `--json` | stdout carries only a JSON summary (one line); the progress lines, the `s3probe: OK` line and any failure go to stderr |
| `--reps N` | then upload the first piece again and download it, `N` times each, and print the latency distribution (no new data is stored) |
| `--ab MS` | with `--reps`: alternate between no hedging and hedging after `MS` ms (a second copy of a slow request), to compare them |
| `--mem BYTES` | memory for transfers in flight, in bytes or with a `k`, `m` or `g` suffix (default 64 MiB) |

The options are checked before `bloom` connects: an unknown option, a missing value, a value that is not a number (`--n`, `--par`, `--reps`, `--ab`) or not a size (`--size`, `--mem`), `--n 0`, `--par` outside 1 to 32, or `--n` times `--size` above 1 GiB is a usage error (exit 64). After the server's limits are applied to `--size`, `--n` times the piece size must still be between one piece and 1 GiB (exit 64 otherwise). Failures (`MISMATCH ...`, `GET ... failed`, `s3probe: FAIL ...`) go to stderr.

```
$ bloom demo s3probe
chunk store: enabled=true chunk 30000 extent 32..279 chunks (pref 140) max 8 per call, url ttl 900 s, scheme s3-presigned-v2, read plan max 67108864 B, hash 1
probe s3probe-1797124952-118243907-5f0c2a91 ino 1794: 8 extents of 4200000 B (140 chunks), 8 parallel PUTs
PUT: 8 uploaded, 0 already stored, 0 renewed after expiry, 0.04 s wall, 893.4 MiB/s aggregate
commit: 1120 pointer rows in 91 ms, size published 33600000 B
GET: 8 remote segment(s) 32.0 MiB + 0 B inline, 0.04 s wall (incl. ReadPlan), 715.8 MiB/s, verified sha256+crc32c, mismatches 0
latency ms  PUT p50 26 p95 30 max 30 | GET(extent) p50 26 p95 26 max 26 | GET(1 chunk, ranged) p50 2 p95 2 max 2
transport: requests 24 retries 0 resumes 0 hedges 0 expired 0 corrupt 0 connects 24 reused 0 up 33600000 B down 33840000 B
s3probe: OK (33600000 B verified)

$ bloom demo s3probe --json 2>/dev/null
{"extents":8,"extent_bytes":4200000,"par":8,"put_mib_s":829.42,"put_ms":{"p50":28,"p95":32,"max":32},"get_ms":{"p50":24,"p95":25,"max":25},"get_chunk_ms":{"p50":2,"p95":2,"max":2},"retries":0,"hedges":0,"mismatches":0,"verified_bytes":33600000}
```

With `--json`, stdout is the JSON object and nothing else; `s3probe: OK ...` (or `s3probe: FAIL ...`) is on stderr, and the exit code says the same. The figures above come from a local test store; a real S3 store is slower.

On a server without an object store:

```
$ bloom plain s3probe
chunk store: enabled=false chunk 0 extent 0..0 chunks (pref 0) max 0 per call, url ttl 0 s, scheme , read plan max 0 B, hash 0
s3probe: this server has no object store (the chunk store is disabled)
$ echo $?
11
```

Exit codes: 0 ok, 1 error or a mismatch, 5 no such volume, 11 the server has no object store, 64 bad option or value (also: `N` x `BYTES` is not between one piece and 1 GiB), 130 / 143 interrupted by Ctrl-C / SIGTERM (the test file was removed).

Server: needs an object store (`BLOOMD_CHUNK_STORE`, or `[object_store]` in the server's config file; see [OPERATIONS.md](OPERATIONS.md)).

---

## Exit codes

| code | meaning | commands |
|---|---|---|
| 0 | success | all |
| 1 | error (the message, on stderr, says which); also: a feature is off on the server, a merge still busy after its retries | all |
| 2 | merge refused because of conflicts; nothing was applied | merge |
| 3 | too large: the server refused the operation as too big; do not retry it as is, split it (commit or merge in smaller steps) | commit, merge, and any command the server answers this way |
| 4 | the tag name exists or collides with a branch or commit name; undelete-branch: a branch or tag with this name exists now | tag, undelete-branch |
| 5 | unknown name: a tag, branch or commit; undelete-branch: nothing to bring back; also an unknown volume (`bloom: no such volume 'NAME'`): a read-only command, or one that never creates a volume, on a volume that does not exist | tag, untag, resolve, delete-branch, undelete-branch, mount; no such volume: every command on a volume |
| 6 | invalid tag name | tag |
| 7 | `--strict`: a local mount of the branch that may still buffer data (a mount that answers it buffers nothing does not count) | tag |
| 8 | refused without `--force` / `--yes` (unmerged work, tag deletion, volume deletion) | delete-branch, untag, delete-volume |
| 9 | the branch is busy (a merge is running): try again | delete-branch |
| 10 | protected branch: `main` (and any branch the server protects) cannot be deleted, with or without `--force` | delete-branch |
| 11 | the server has no object store | s3probe |
| 64 | usage: unknown command or option, missing, extra or bad arguments (an argument a command does not use, a LIMIT or size that is not a number, a `BLOOM_MERGE_RETRIES` that is not a number), no server configured, invalid config file; `bloom` alone. Checked before connecting | all |
| 130, 143 | interrupted by Ctrl-C / SIGTERM (the test file was removed) | s3probe |
| 75 | data was not delivered: something the mount buffered could not be stored on the server | flush, umount, mount `--foreground`, tag `--flush` |

## Environment variables

Of the command line:

| variable | meaning |
|---|---|
| `BLOOM_URL` | the server's URL (`http://...` or `https://...`) |
| `BLOOM_CA` | the CA certificate (PEM file) for an `https` URL |
| `BLOOM_TOKEN_FILE` | the file that holds your token |
| `BLOOM_CONFIG` | the config file to read instead of the default one |
| `XDG_CONFIG_HOME` | the default config file is `$XDG_CONFIG_HOME/bloom/config` (else `~/.config/bloom/config`); an empty `XDG_CONFIG_HOME` (or `HOME`, or `BLOOM_CONFIG`) counts as unset |
| `BLOOM_MERGE_RETRIES` | how many times `merge` tries when the server answers "busy" (default 20; not a whole number: exit 64); the old name `BLOOMD_MERGE_RETRIES` is still read when this one is not set |
| `BLOOM_UMOUNT_WAIT_S` | how long `umount` waits for the mount process to end, in seconds (default 60) |
| `XDG_RUNTIME_DIR` | where a mount puts the control socket that `flush`, `umount` and `tag --flush` use (else `/tmp`) |

Of the mount (read by `bloom VOLUME mount`):

| variable | meaning |
|---|---|
| `BLOOM_OPT` | the client options, as `--opt` (the option wins) |
| `BLOOM_COHERENT` | as `--coherent` |
| `BLOOM_VERBOSE=1` | the mount prints its options and a summary at the end |
| `BLOOM_WORK_TTL_MS` | with `--work`: how long the kernel caches names and attributes, in ms (default 3600000, one hour) |
| `BLOOM_WORK_RETAIN=0` | with `--work`: do not keep the mount's own view of the operations it sent |

The other variables of the mount (pack size, caches, flush timing, diagnostics) are listed in [CLIENT.md, "Knobs"](CLIENT.md#knobs-all-optional-environment-variables-of-the-mount). Known limits and deviations from POSIX are in [LIMITS.md](LIMITS.md).
