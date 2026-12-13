#!/usr/bin/env python3
"""Generates docs/PROTOCOL.md from the comments of proto/bloom_fs.proto: the conventions block, one table row per RPC with the comment that sits on or above it, and the messages that carry comments (on the message or on any of its fields), each with a table of its fields and their comments.
A section marker (`// --- title: text ---`) becomes a bold row of the RPC table inside the service, and a heading in the message part. A marker that does not end with `-` continues on the comment lines that follow it.
usage: scripts/gen-protocol-md.py > docs/PROTOCOL.md"""
import re, sys, pathlib
src = pathlib.Path(__file__).resolve().parent.parent / "proto" / "bloom_fs.proto"
lines = src.read_text().splitlines()
head = []
for l in lines:
    if l.startswith("//"): head.append(l[2:].lstrip(" ")) if l.strip() != "//" else head.append("")
    else: break
svc_start = next(i for i, l in enumerate(lines) if l.startswith("service "))
svc_end = next(i for i in range(svc_start + 1, len(lines)) if lines[i].startswith("}"))

def cell(text):
    return text.replace("|", "\\|")

def marker(s):
    """A section marker line -> (title, rest of the text, open). 'chunk store: file data ...' -> ('chunk store', 'file data ...')."""
    text = s.strip("/- ").strip()
    cut = [i for i in (text.find(":"), text.find(" ("), text.find(";")) if i > 0]
    title, rest = (text[:min(cut)].strip(), text[min(cut):].lstrip(":; ").strip()) if cut else (text, "")
    return title, rest, not s.endswith("-")

out = ["# Protocol: bloomfs.v1", "", "Generated from `proto/bloom_fs.proto` by `scripts/gen-protocol-md.py`; the proto file is the source of truth.", "", "## Conventions, errors and retry rules", "", "```text"] + head + ["```", "", "## RPCs", "", "| RPC | request -> response | notes |", "|---|---|---|"]

# RPC table: only the service block
rows, pend, open_sec = [], [], None
for l in lines[svc_start + 1:svc_end]:
    s = l.strip()
    if s.startswith("// ---"):
        title, rest, is_open = marker(s)
        sec = [title, [rest] if rest else []]
        rows.append(sec); open_sec = sec if is_open else None; pend = []
        continue
    if s.startswith("//"):
        (open_sec[1] if open_sec else pend).append(s[2:].strip()); continue
    open_sec = None
    m = re.match(r"rpc (\w+)\((\w+)\) returns \((\w+)\);\s*(//\s*(.*))?", s)
    if m:
        rows.append(f"| `{m.group(1)}` | `{m.group(2)}` -> `{m.group(3)}` | {cell(' '.join(pend + ([m.group(5)] if m.group(5) else [])))} |"); pend = []
    elif s: pend = []
for r in rows:
    out.append(r if isinstance(r, str) else f"| **{cell(r[0])}** | | {cell(' '.join(r[1]))} |".replace("|  |", "| |"))

# Messages: everything outside the service block; top-level section markers become headings
out += ["", "## Messages with documented semantics", "", "### Common types", ""]

FIELD = re.compile(r"((?:repeated|optional)\s+)?(map<[^>]+>|[\w.]+)\s+(\w+)\s*=\s*(\d+)\s*(?:\[[^\]]*\])?\s*;")
TOKEN = re.compile(r"//[^\n]*|/\*.*?\*/|\n|oneof\s+(\w+)\s*\{|\}|" + FIELD.pattern, re.S)

def fields_of(body):
    """The fields of a message body -> [(name, number, type, comment)], in order. A comment belongs to a field when it is on
    the field's line after it (`// ...` or `/* ... */`), or on the lines right above it (`// ...` alone on its lines)."""
    res, above, last, oneof, fresh_line = [], [], None, None, True
    for m in TOKEN.finditer(body):
        t = m.group(0)
        if t == "\n": last, fresh_line = None, True; continue
        if t.startswith("//") or t.startswith("/*"):
            text = t[2:-2] if t.startswith("/*") else t[2:]
            text = " ".join(text.split())
            if last is not None: res[last][3].append(text)
            elif fresh_line: above.append(text)
            continue
        fresh_line = False
        if t == "}": oneof, last = None, None; continue
        if m.group(1): oneof, last = m.group(1), None; continue
        kind = (m.group(2) or "").strip()
        typ = f"`{kind} {m.group(3)}`" if kind else f"`{m.group(3)}`"
        if oneof: typ = f"{typ} (oneof `{oneof}`)"
        res.append([m.group(4), m.group(5), typ, above]); above = []; last = len(res) - 1
    return [(n, num, typ, " ".join(c)) for n, num, typ, c in res]

def message_block(start):
    """From the line `message X {` -> (end line index, body text, comment after the closing brace)."""
    depth, body, i = 0, [], start
    while True:
        l = lines[i]
        code = re.sub(r"//.*|/\*.*?\*/", "", l)
        for ch in code:
            if ch == "{": depth += 1
            elif ch == "}": depth -= 1
        body.append(l)
        if depth <= 0 and "{" in "".join(body): break
        i += 1
    text = "\n".join(body)
    open_at, close_at = text.index("{"), text.rindex("}")
    after = text[close_at + 1:].strip()
    after = " ".join(after[2:].split()) if after.startswith("//") else ""
    return i, text[open_at + 1:close_at], after

buf, sec, open_sec = [], None, None
def flush_sec(force):
    global sec
    if sec and (force or sec[1]):
        out.extend([f"### {sec[0]}", ""] + ([" ".join(sec[1]), ""] if sec[1] else []))
        sec = None
i = len(head)
while i < len(lines):
    l = lines[i]; s = l.strip()
    if svc_start <= i <= svc_end: i += 1; continue
    if l.startswith("// ---"):
        title, rest, is_open = marker(s)
        sec = [title, [rest] if rest else []]          # a marker right after another one replaces it
        open_sec = sec if is_open else None; buf = []
        i += 1; continue
    if s.startswith("//"):
        (open_sec[1] if open_sec else buf).append(s[2:].strip()); i += 1; continue
    open_sec = None
    if s: flush_sec(False)                          # a section with text is shown even when none of its messages is documented
    m = re.match(r"message (\w+)", s)
    if m:
        end, body, after = message_block(i)
        fields = fields_of(body)
        if (buf or after or any(f[3] for f in fields)) and m.group(1) != "Empty":
            flush_sec(True)
            out += [f"#### {m.group(1)}", ""] + ([" ".join(buf), ""] if buf else []) + ([after, ""] if after else [])   # after: the comment after the closing brace
            if fields:
                out += ["| field | type | notes |", "|---|---|---|"]
                out += [f"| `{n}` = {num} | {typ} | {cell(c)} |" for n, num, typ, c in fields] + [""]
        i = end
    if s: buf = []
    i += 1
sys.stdout.write("\n".join(out) + "\n")
