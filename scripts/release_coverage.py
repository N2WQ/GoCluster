"""Resolve committed outcomes, never inferring delivery from document status."""
import json
import os
from pathlib import Path
import re
import subprocess

ANCHOR = "22a5cc0abb2d967b8542ab7c0f475f4aebe5314b"
ADOPTION = "3f91e9b5b3c65b6b55b14f1be58b535363f6d0e1"
# Only the supervised offline hook sets this limit. Its parent bounds the
# whole process tree, including the time spent waiting for a pipe read.
HOOK_OUTPUT_LIMIT = None
ENTRY = "docs/release/entries/"
MAP = "docs/release/mappings/"
RECORD = re.compile(r"docs/(?:decisions/(ADR-\d{4})|troubleshooting/(TSR-\d{4}))-[\w.-]+\.md$")
ROUTINE = {
    "tests": ("internal", "Test maintenance", "Updated automated checks", "to catch regressions."),
    "site-copy": ("website", "Website wording", "Revised site wording", "to make guidance easier to follow."),
    "agent-docs": ("internal", "Agent guidance", "Updated coding instructions", "to keep development checks consistent."),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def git(*args, ok=(0,)):
    command = ["git", "--no-replace-objects", *args]
    if HOOK_OUTPUT_LIMIT is None:
        proc = subprocess.run(command, stdout=subprocess.PIPE, timeout=60)
        output = proc.stdout
    else:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
            output = proc.stdout.read(HOOK_OUTPUT_LIMIT + 1)
            if len(output) > HOOK_OUTPUT_LIMIT:
                proc.kill()
                raise ValueError(f"Git {args[0]} output exceeds the hook limit")
    if proc.returncode not in ok:
        raise subprocess.CalledProcessError(proc.returncode, command)
    return output.decode("utf-8")


def baseline(tag=None, *, tip="HEAD"):
    # Local validation uses tags reachable from the commit being checked.
    # CI supplies the published tag and never relies on local tag ordering.
    tags = [tag] if tag else git("tag", "--merged", tip, "--sort=-creatordate",
                                 "--format=%(refname:strip=2)", "--list", "??????r????").splitlines()
    for candidate in tags:
        require(re.fullmatch("[0-9]{6}r[a-f0-9]{4}", candidate), "invalid baseline tag")
        sha = git("rev-parse", "refs/tags/" + candidate + "^{commit}").strip()
        if sha.endswith(candidate[-4:]) and git("merge-base", ANCHOR, sha).strip() == ANCHOR:
            return sha
        require(not tag, "published tag does not match the release boundary")
    return ANCHOR


def paths(*args):
    return set(filter(None, git(*args).split("\0")))


def record(path):
    match = RECORD.fullmatch(path)
    return next(filter(None, match.groups())) if match else None


def read(rev, path):
    if rev == "worktree":
        p = Path(path)
        require(p.resolve().is_relative_to(Path.cwd()) and not p.is_symlink()
                and p.stat().st_size <= 524288, f"unsafe input {path}")
        return p.read_text(encoding="utf8")
    spec = f"{rev}:{path}"
    require(int(git("cat-file", "-s", spec)) <= 524288, f"oversized input {path}")
    return git("cat-file", "blob", spec).replace("\r\n", "\n")


def inspect(entries, before, after):
    env = {k: v for k, v in os.environ.items() if k not in ("GOOS", "GOARCH")}
    request = json.dumps(dict(entries=entries, before=before, after=after), ensure_ascii=False).encode()
    require(len(request) <= 16 << 20, "release inputs too large")
    proc = subprocess.run(["go", "run", "./cmd/release_impact"], input=request, stdout=subprocess.PIPE,
                          env=dict(env, CGO_ENABLED="0"), timeout=180, check=True)
    return json.loads(proc.stdout)


def tree(rev):
    if rev == "worktree":
        return (paths("ls-files", "-z", "--cached", "--others", "--exclude-standard")
                - paths("ls-files", "-z", "--deleted"))
    return paths("ls-tree", "-rz", "--name-only", rev)


def public(paths_set, rev, read_source=read):
    data = {}
    for path in sorted(paths_set):
        if not re.fullmatch(r"data/config/[^/]+\.ya?ml", path):
            continue
        name = path.split("/")[-1]
        require(name.lower() != "openai.yaml", "private YAML in public directory")
        data[name] = read_source(rev, path)
    return data


def catalogue(base, tip, changed):
    old, new = tree(base), tree(tip)
    refs, mappings, sources, previous = {}, {}, {}, {}
    # Older blocks still reserve their IDs. Filter by heading so checks never
    # include an entire repository of incident narratives in the helper input.
    source = "HEAD" if tip == "worktree" else tip
    grep = git("grep", "-lz", "^## Release impact", source, "--",
               "docs/decisions", "docs/troubleshooting", ok=(0, 1))
    reserved = {p.split(":", 1)[1] for p in grep.split("\0") if p}
    # Bound retained text before constructing the Go helper's JSON envelope.
    remaining = 16 << 20

    def source_text(rev, path):
        nonlocal remaining
        text = read(rev, path)
        remaining -= len(text.encode())
        require(HOOK_OUTPUT_LIMIT is None or remaining >= 0, "release inputs too large")
        return text
    for path in sorted(new):
        ref = record(path)
        if ref:
            require(ref not in refs, f"duplicate record {ref}")
            refs[ref] = path
        if path.startswith(MAP) and path in changed:
            sha = Path(path).stem
            require(re.fullmatch("[0-9a-f]{40}", sha) and path == MAP + sha + ".json", path)
            ids = json.loads(source_text(tip, path))
            require(isinstance(ids, list) and ids and all(isinstance(i, str) for i in ids)
                    and len(set(ids)) == len(ids), f"invalid mapping {path}")
            mappings[sha] = ids
        if path.startswith(ENTRY) or (ref and path in changed | reserved):
            sources[path] = source_text(tip, path)
    for path in changed & old:
        if path.startswith(MAP):
            require(path in new and read(base, path) == read(tip, path), f"changed mapping {path}")
        if record(path) or path.startswith(ENTRY):
            previous["old/" + path] = source_text(base, path)
    parsed = inspect(sources | previous, public(changed & old, base, source_text),
                     public(changed & new, tip, source_text))
    blocks = parsed.get("entries") or {}
    for path in previous:
        if path in blocks:
            require(blocks[path] == blocks.get(path[4:]), f"published impact changed {path[4:]}")
    entries, introduced = {}, {}
    for path, item in blocks.items():
        if path.startswith("old/"):
            continue
        key = item["id"]
        require(key not in entries and key not in ROUTINE, f"duplicate impact {key}")
        if path.startswith(ENTRY):
            require(path == ENTRY + key + ".yaml", f"wrong entry filename {path}")
        else:
            ref = record(path)
            if ref.startswith("ADR") and path in changed and "old/" + path not in blocks:
                require(re.search(r"(?m)^- Status: Accepted\s*$", sources[path]), f"unaccepted {ref}")
            item["references"] = sorted(set(item.get("references", [])) | {ref})
        for ref in item.get("references", []):
            require(ref in refs, f"missing {ref}")
        if item["operator_action"] != "none" or item.get("configuration"):
            require(set(item["audience"]) & {"server", "configuration"},
                    f"{key}: an operator action needs server or configuration coverage")
        entries[key] = item
        if path in changed and "old/" + path not in blocks:
            introduced[path] = key
    return entries, introduced, refs, mappings, parsed.get("changes") or {}


def is_test(path):
    return (path.endswith("_test.go") or "/test/" in path or
            bool(re.fullmatch(r"scripts/(?:qualification/)?test[-_][\w.-]+\.(?:py|ps1)", path)))


def allowed(path, ids, audiences):
    if is_test(path):
        return "tests" in ids or bool(audiences)
    if path.startswith("cloudflare/gocluster-site/"):
        # The public summary is website copy. Other text files can control crawler behavior.
        copy_path = (path.endswith((".html", ".md", "/sitemap.xml"))
                     or path == "cloudflare/gocluster-site/site/llms.txt")
        return "website" in audiences or ("site-copy" in ids and copy_path)
    if path.startswith("cloudflare/gocluster-pilot/"):
        return "console" in audiences
    if path.startswith("data/config/") and path.endswith((".yaml", ".yml")):
        return bool(audiences & {"configuration", "server"})
    if path.endswith(".go") and not path.startswith("cmd/"):
        return bool(audiences & {"server", "internal"})
    if audiences:
        return True
    return "agent-docs" in ids and (path in {"AGENTS.md", "VALIDATION.md", ".github/copilot-instructions.md"}
            or (path.startswith((".agents/", ".claude/", "docs/")) and path.endswith(".md") and not record(path)))


def revisions(base, tip):
    end = "HEAD" if tip == "worktree" else tip
    require(git("merge-base", base, end).strip() == base, "release baseline must be an ancestor")
    commits = git("rev-list", "--max-count=2001", "--reverse", "--topo-order", f"{base}..{end}").split()
    require(len(commits) <= 2000, "release range exceeds 2000 commits")
    return commits + (["worktree"] if tip == "worktree" else [])


def delta(sha, pending):
    if sha == "worktree":
        names = paths("diff", "--no-renames", "--name-only", "-z", "HEAD")
        names |= paths("ls-files", "--others", "--exclude-standard", "-z")
        return names, pending
    # Combined diff accounts for content resolved differently from every parent.
    names = paths("diff-tree", "--root", "-r", "-c", "--no-renames", "--name-only", "--no-commit-id", "-z", sha)
    ids = git("show", "-s", "--format=%(trailers:key=Release-Impact,valueonly)", sha).splitlines()
    return names, [s.strip() for s in ids if s.strip()]


def reversed_pairs(commits):
    # A message is only a hint. Compare the exact path, mode and blob pairs,
    # including deletes and binaries, before cancelling an unreleased change.
    cancelled = set()
    for sha in reversed(commits):
        if sha in cancelled or sha == "worktree":
            continue
        message = git("show", "-s", "--format=%B", sha)
        match = re.search(r"(?m)^This reverts commit ([0-9a-f]{40})\.$", message)
        if not match or match[1] not in commits or match[1] in cancelled:
            continue
        prior = match[1]
        opts = ["diff-tree", "-r", "--no-commit-id", "--raw", "--no-renames", "-z", "--no-abbrev"]
        before = git(*opts, prior + "^", prior)
        if before and before == git(*opts, sha, sha + "^"):
            cancelled.update((sha, prior))
    return cancelled


def superseded(active, entries):
    # Only a replacement in this range can withdraw a current outcome.
    # Never let consolidation silently lose an audience, action or record.
    parents = {}
    for key in sorted(active):
        row = entries[key]
        for prior in row.get("supersedes", []):
            require(prior in entries and prior not in ROUTINE, f"invalid predecessor {prior}")
            require(prior not in parents, f"conflicting replacements for {prior}")
            parents[prior] = key
            if prior not in active:
                continue
            old = entries[prior]
            require(set(old["audience"]) <= set(row["audience"]), f"{key}: lost audience from {prior}")
            require(set(old.get("references", [])) <= set(row.get("references", [])),
                    f"{key}: lost references from {prior}")
            require(old["operator_action"] != "required" or row["operator_action"] == "required",
                    f"{key}: lost required action from {prior}")
    for prior in parents:
        visited = set()
        while prior in parents:
            require(prior not in visited, "cyclic supersession")
            visited.add(prior)
            prior = parents[prior]
    return parents.keys()


def cover(base, tip, pending=()):
    commits = revisions(base, tip)
    changed = paths("diff", "--name-only", "--no-renames", "-z", base, *([] if tip == "worktree" else [tip]))
    if tip == "worktree":
        changed |= paths("ls-files", "--others", "--exclude-standard", "-z")
    entries, introduced, refs, mappings, changes = catalogue(base, tip, changed)
    for key, (area, title, summary, reason) in ROUTINE.items():
        entries[key] = dict(id=key, audience=[area], title=title, summary=summary,
                            reason=reason, operator_action="none")
    for path in changed:
        if path.startswith(MAP) and path in changed:
            sha = Path(path).stem
            require(sha in commits or (sha in BRIDGE and base in BRIDGE | {ADOPTION}),
                    f"mapping outside release range {sha}")
    active, seen = set(), set()
    available = set(introduced.values()) | ROUTINE.keys()
    mapped = {i for target in mappings.values() for i in target}
    require(not (set(introduced.values()) & ROUTINE.keys()), "reserved outcome ID")
    cancelled = reversed_pairs(commits)
    for sha in commits:
        if sha in cancelled:
            continue
        names, trailers = delta(sha, pending)
        # A correction is authoritative for the trailer list, including typos.
        # Implicit introductions still need to be represented.
        ids = set(mappings.get(sha, trailers))
        implicit = {introduced[p] for p in names if p in introduced and p not in seen}
        # Only new entry paths participate in implicit introductions. Do
        # not retain transient paths from every tree in the release range.
        seen.update(introduced.keys() & names)
        ids |= implicit - mapped
        files = {p for p in names if not p.startswith((MAP, "docs/code-maps/"))}
        if not files and not ids:
            continue
        if not ids and all(p.startswith(ENTRY) and introduced.get(p) in mapped for p in files):
            continue
        require(ids, f"{sha}: missing Release-Impact trailer or entry")
        require(ids <= available, f"{sha}: unknown or stale impact {ids - available}")
        areas = {a for key in ids - ROUTINE.keys() for a in entries[key]["audience"]}
        linked = {r for key in ids for r in entries[key].get("references", [])}
        for path in files:
            require(allowed(path, ids, areas), f"{sha}: outcome does not cover {path}")
            ref = record(path)
            if ref:
                require(ref in linked, f"{sha}: account for {ref}")
        active |= ids
    active -= superseded(active, entries)
    outcomes = [entries[k] for k in sorted(active)]
    declared = set()
    for item in outcomes:
        for row in item.get("configuration", []):
            pair = row["file"], row["setting"]
            require(pair not in declared, f"conflicting configuration {pair}")
            declared.add(pair)
    for file, keys in changes.items():
        for key in keys:
            require(any(file == f and (key == k or key.startswith(k + ".")) for f, k in declared),
                    f"unexplained setting {file} {key}")
    return outcomes, refs


# Authoritative pre-adoption SHAs are populated below for staggered cutover.
BRIDGE = {
    "3f91e9b5b3c65b6b55b14f1be58b535363f6d0e1",
    "db102b4d35af286926865720d330b1fa0451b463",
    "b8330c2340be7829e8e8122cf9857625972189c7",
    "611e9f239b00e8feef5776fac3f71b3db961a45f",
    "137f8601b1d8be070b1809ee8b60092ec1c3640f",
    "5a87006ba700c3d801bb1e260f39a3dfa5a30c1a",
    "a42f368bffc94cdd1e06810080dd23ba9c862a16",
    "85422ba269167846e9431f40c32347a762e756f6",
}
