"""Release report identity shared by native inspection and the bounded publisher."""
import re

if __package__:
    from .receipt import FILES
else:
    from receipt import FILES


def validate(name, raw, identity):
    if not 0 < len(raw) <= 125000:
        raise ValueError("invalid release notes size")
    text = raw.decode("utf-8")
    titles = {"CHANGELOG.md": "Changelog", "UPGRADE.md": "Upgrade guide"}
    lines = text.split("\n")
    expected = {
        "# ": [f"# GoCluster {identity['tag']} — {titles[name]}"],
        "## Upgrade from ": [f"## Upgrade from {identity['base_tag']} to {identity['tag']}"],
        "- Baseline commit: ": ["- Baseline commit: " + identity["base"]],
        "- Candidate commit: ": ["- Candidate commit: " + identity["sha"]],
        "- Built: ": ["- Built: " + identity["built"]],
        "- Asset: ": ["- Asset: " + filename for filename in
                       identity.get("assets", FILES)],
    }
    if (lines[0] != expected["# "][0] or lines[-1] or re.search(r"[\x00-\x09\x0b-\x1f\x7f]", text)
            or any(sorted(line for line in lines if line.startswith(prefix)) != sorted(values)
                   for prefix, values in expected.items())):
        raise ValueError(f"{name} release notes do not match this build")
    return text
