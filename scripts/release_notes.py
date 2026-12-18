"""Render the two release audiences from one checked range. No network or publication."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

from qualification import documents, receipt
from release_coverage import ANCHOR, cover, git, require

REPO = "https://github.com/N2WQ/GoCluster"
SECTIONS = {"server": "Server", "console": "Web console", "website": "Website",
            "configuration": "Configuration", "internal": "Internal engineering"}
DISCLAIMER = ("Web console and website entries describe repository changes. Deployment to "
              "ui.n2wq.com and n2wq.com is separate. Availability may differ.")
LEGACY = ("Historical preview generated automatically outside the reviewed window. "
          "This may not reveal all required actions. Check the full source "
          "comparison and CONFIG-DIFF.md for changes before upgrading.")


def applies(item):
    return bool({"server", "configuration"}.intersection(item["audience"]) or item.get("configuration"))


def section(item):
    if item.get("configuration") and "server" not in item["audience"]:
        return "configuration"
    return next(key for key in SECTIONS if key in item["audience"])


def settings(item):
    return [f"- `{row['file']}` · `{row['setting']}` — {row['change']}. "
            f"Shipped {row['shipped']}. If omitted, {row['omitted']}. Activation — {row['activation']}."
            for row in item.get("configuration", [])]


def prose(item):
    return " ".join(filter(None, (item["summary"], item["reason"], item.get("impact"))))


def render(name, identity, items, refs, legacy=False):
    full = name == "CHANGELOG.md"
    tag, base, sha = identity["tag"], identity["base"], identity["sha"]
    selected = [i for i in items if full or applies(i)]
    title = "Changelog" if full else "Upgrade guide"
    lines = [f"# GoCluster {tag} — {title}", "",
             "Download the archive for your platform. GitHub source archives contain developer files only.",
             "", f"## Upgrade from {identity['base_tag']} to {tag}", ""]
    if legacy:
        lines += [LEGACY, ""]
    elif full:
        highlights = [i["title"] for i in selected if section(i) != "internal"]
        lines += [" · ".join(highlights[:3]) or "Engineering maintenance.", ""]
    lines += ["## Before you upgrade", ""]
    actions = [i for i in selected if applies(i) and i["operator_action"] != "none"]
    if not legacy and not any(i["operator_action"] == "required" for i in actions):
        lines += ["No required node changes identified.", ""]
    for rank in ("required", "recommended", "optional"):
        for item in actions:
            if item["operator_action"] == rank:
                lines.append(f"- **{rank.capitalize()}** — {item['title']}. {item['recommendation']}")
    if actions:
        lines.append("")
    lines += ["Back up the installation and private configuration before upgrading.", ""]
    if full:
        lines += [DISCLAIMER, ""]
    for area, heading in SECTIONS.items():
        group = [i for i in selected if section(i) == area]
        rows = [line for i in selected for line in settings(i)] if area == "configuration" else []
        if not group and not rows:
            continue
        lines += ["## " + heading, ""]
        for item in group:
            lines.append(f"- **{item['title']}** — {prose(item)}")
            if item.get("recommendation") and item not in actions:
                lines.append("  " + item["recommendation"])
        lines += rows + [""]
    lines += ["## Technical references", ""]
    for item in selected:
        links = [f"[{ref}]({REPO}/blob/{sha}/{refs[ref]})" for ref in item.get("references", [])]
        if links:
            lines.append(f"- {item['title']} — " + " · ".join(links))
    lines += [f"- [Full source comparison]({identity.get('repository', REPO)}/compare/{base}...{sha})",
              "- CONFIG-DIFF.md and data/config-bundle.json in the download",
              f"- Baseline commit: {base}", f"- Candidate commit: {sha}", f"- Built: {identity['built']}"]
    if full:
        parent = os.environ.get("HISTORY_PARENT", "0" * 40)
        require(re.fullmatch("[0-9a-f]{40}", parent), "invalid history parent")
        lines.append("- History parent: " + parent)
    lines.extend("- Asset: " + asset for asset in sorted(identity.get("assets", receipt.FILES)))
    raw = ("\n".join(lines) + "\n").encode()
    documents.validate(name, raw, identity)
    return raw


def inputs(identity):
    base = identity["base"]
    if subprocess.run(["git", "merge-base", "--is-ancestor", ANCHOR, base], timeout=30).returncode:
        require(not os.environ.get("HISTORY_PARENT"), "out-of-coverage automatic baseline")
        return [], {}, True
    items, refs = cover(base, identity["sha"])
    return items, refs, False


def verify(data, identity):
    """Reject common omissions even if all four archives agree."""
    items, refs, legacy = inputs(identity)
    for name in ("CHANGELOG.md", "UPGRADE.md"):
        text = data[name]
        full = name == "CHANGELOG.md"
        expected_titles = []
        for row in items:
            if not full and not applies(row):
                continue
            expected_titles.append(row["title"])
            for field in ("summary", "reason", "impact", "recommendation"):
                require(not row.get(field) or row[field] in text, f"{name}: missing {row['id']} {field}")
            for cfg in row.get("configuration", []):
                require(all(val in text for val in cfg.values()), f"{name}: incomplete configuration")
            for ref in row.get("references", []):
                require(f"/blob/{identity['sha']}/{refs[ref]}" in text, f"{name}: missing {ref}")
        sections = re.split(r"^## (.+)$", text, flags=re.M)
        titles = [title for heading, content in zip(sections[1::2], sections[2::2])
                  if heading in SECTIONS.values() for title in re.findall(r"^- \*\*(.+?)\*\* — ", content, re.M)]
        require(sorted(titles) == sorted(expected_titles), f"{name}: wrong outcomes")
        require((DISCLAIMER in text) == full, f"{name}: incorrect audience")
        require(text.encode() == render(name, identity, items, refs, legacy), f"{name}: altered document")


def baseline(tag=None):
    # Offline closeout can use a reachable release tag. CI passes the actual
    # latest published tag and the scheduled comparison binds its own full SHA.
    tags = [tag] if tag else git("tag", "--merged", "HEAD", "--sort=-creatordate",
                                 "--list", "??????r????").splitlines()
    for candidate in tags:
        require(re.fullmatch("[0-9]{6}r[a-f0-9]{4}", candidate), "invalid baseline tag")
        sha = git("rev-parse", "refs/tags/" + candidate + "^{commit}").strip()
        if sha.endswith(candidate[-4:]) and git("merge-base", ANCHOR, sha).strip() == ANCHOR:
            return sha
        require(not tag, "published tag does not match the release boundary")
    return ANCHOR


def main():
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest="command", required=True)
    check = actions.add_parser("check")
    check.add_argument("--worktree", action="store_true")
    check.add_argument("--impact", action="append", default=[])
    check.add_argument("--base")
    check.add_argument("--published-tag")
    build = actions.add_parser("build")
    for key in ("sha", "base", "tag", "base-tag", "built", "out"):
        build.add_argument("--" + key, required=True)
    build.add_argument("--repository", default=REPO)
    build.add_argument("--assets", nargs="+", required=True)
    args = parser.parse_args()
    if args.command == "check":
        require(not args.impact or args.worktree, "pending IDs require --worktree")
        outcomes, _ = cover(args.base or baseline(args.published_tag), "worktree" if args.worktree else "HEAD", args.impact)
        print("Covered outcomes:", ", ".join(i["id"] for i in outcomes))
        return
    identity = vars(args)
    require(git("rev-parse", "HEAD").strip() == args.sha, "wrong build checkout")
    items, refs, legacy = inputs(identity)
    for name in ("CHANGELOG.md", "UPGRADE.md"):
        with (Path(args.out) / name).open("xb") as f:
            f.write(render(name, identity, items, refs, legacy))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"Release coverage failed: {error}")
