# Commit titles

Use a lowercase type, an optional component in parentheses, an optional
breaking-change marker `!`, a colon, one space and a nonblank description.
Types start with an ASCII letter and may also contain digits and hyphens.
Use a single component without whitespace, parentheses, colons or exclamation
marks. Choose an accurate type such as `feat`, `fix`, `docs`, `test`, `perf`,
`data`, `config` or `chore`. The first line stands alone.

- `fix: restore presets`
- `feat(console): show station counts`
- `merge(main): integrate origin/main`
- `revert(console): undo 1234567 station counts`

Humans and agents retain merge and revert identity in the title or body.
The checker validates syntax. The author checks meaning and provenance.
Supply a title with `git merge -m`, or edit the message for a revert. If a
merge has already stopped at the hook, inspect `git status` and complete
the pending merge with a valid commit message. Review generated messages
before pushing. Some Git operations skip commit-msg entirely.

## Check and enable

Run from the repository root using Python 3.10+ and Git. Main updates need
Git with `--attr-source` support (tested with Git 2.43 and 2.56). On Linux use
`python3` if needed. Windows fixtures use Git with `git hook run --to-stdin`.
The checker has no external Python dependencies.

```powershell
python -B scripts/commit_titles.py title "fix(filter): restore presets"
python -B scripts/commit_titles.py history HEAD
python -B scripts/test_commit_titles.py
python -B scripts/install_commit_titles.py install
python -B scripts/install_commit_titles.py refresh
python -B scripts/install_commit_titles.py status
```

Use `install` for a new clone or `refresh` for an existing installation,
then `status`. Keep Git idle across all linked worktrees. The installer places
launchers and private copies of the checkers, generator and frozen history in the shared
Git hooks directory. Linked worktrees use that copy even on old branches.
Keep the installing Python interpreter available. Installation refuses
hooksPath overrides, conflicting hooks and unrecognized LFS wrappers.
The recognized Git LFS pre-push wrapper is saved. After validation LFS
receives the original arguments and complete input once. Its failure
blocks the push. Other hooks remain unchanged.

To roll back, run `python -B scripts/install_commit_titles.py remove`.
Refresh from a reviewed checkout after checker or generator changes. Refresh
keeps the launchers, interpreter and original LFS hook, verifies the old bundle
before replacing it and restores it if verification fails. Never regenerate
the history snapshot. Check status after changing
Git LFS, Git configuration or Python. If installation is interrupted or files
have changed, stop Git operations and inspect the shared hooks directory,
the `gocluster-titles/manifest.json` checksums and saved `original-pre-push`
before recovery. If `gocluster-titles.previous` exists after interruption,
preserve both bundles, compare their contents to their manifests and restore
the verified previous directory as `gocluster-titles` before retrying. Preserve
independent hook edits and restore the original
LFS hook before removing incomplete files.

## Main whitespace check

When updating an existing `refs/heads/main` on any remote, the hook checks
the exact change from the remote's advertised commit to the proposed commit
before checking maps or calling LFS. This covers newly added files, merges,
multi-commit pushes, explicit commit IDs and force updates. Fixing an error
in a later local commit is enough if the combined change is clean.

For a pending commit, inspect `git diff --cached --check` after staging all
intended files. For a rejected push, run the printed `git diff --check`
command with both commit IDs. The hook uses Git defaults and attributes
from the outgoing commit, so a local whitespace setting, edited attributes
file or staged repair can give a different answer in the working directory.
Include any repair in the commit you plan to send.

If the old commit is unavailable, fetch the destination branch and review
the new range before trying again. The whitespace check never fetches.
Missing evidence, a failed check or a timeout blocks the entire push.
Each Git command in this check has a 30-second limit. Diagnostics are
limited to 8 KiB of Git output. Other branches, tags, deletions and the
first creation of main have no such range requirement in the hook.
Hosted push CI still requires a nonzero starting commit.
See [ADR-0467](../decisions/ADR-0467-main-whitespace.md).

## Main code map check

Before LFS, any update to the destination `refs/heads/main` must pass the
[code map check](../dev-runbook.md#code-map-completion) for the exact
outgoing tip. This includes creation, merges, explicit SHA pushes and force
updates to any remote. A failure blocks the whole push. Deletions, tags and
other branches alone do not trigger it. Title checks still cover all refs.

The hook reads raw Git objects into temporary storage. It ignores working
files, staged changes, checkout filters and replacement objects. Allow a local
Go toolchain matching the project and a populated default module cache.
The check disables workspace overrides, module downloads, automatic toolchain
upgrades and CGO. It uses the installed generator. A changed generator needs
review and hook refresh. The check allows 180 seconds, 20,000 regular files,
256 MiB of committed file content and 8 MiB of tree listing. Links, submodules
and unsupported paths fail closed. These limits exclude Go build cache space.

For a stale tip, regenerate in the intended source state, review and include
the matching outputs in an authorized commit. A fresh local file alone cannot
repair an existing commit. For a tool failure check Go, dependencies and hook
status. For an unsupported tree or changed generator see
[ADR-0413](../decisions/ADR-0413-code-map-completion.md).

## Main release coverage

Updates to an existing `refs/heads/main` on any remote must pass
[release coverage](release-impact.md#before-updating-main) after maps
and before LFS. The hook reads the outgoing commit, even from a linked
worktree or an explicit commit push. A staged correction cannot fix a
committed omission. A failure or unverifiable range blocks all refs in
the push. Creation, deletion and other destinations have no release check.

Run `python -B scripts/install_commit_titles.py refresh` from a reviewed
checkout with Git idle, then verify `status`. Refresh after changing hook
sources, `scripts/release_coverage.py`, the Go release parser, `go.mod`
or `go.sum`. The hook uses installed copies and the default Go module
cache. If the YAML dependency is missing, populate it from a trusted
checkout with `go mod download gopkg.in/yaml.v3`. No download is
attempted by the release check itself.

Allow 180 seconds for the release check. The hook limits each Git result
to 8 MiB and collected release input to 16 MiB. The release rules also
limit the range to 2,000 commits, each release file to 512 KiB and the
parser request to 16 MiB. See
[ADR-0469](../decisions/ADR-0469-main-release-coverage.md).

## Title checks

The local commit hook rejects bad messages. Before a push, all reachable
new commits on each outgoing tip are checked, including merged branches,
tags and force updates. Deletions introduce no commits. Main CI and manual
CI check the full reachable history at HEAD. Shallow or grafted history
cannot establish compliance. Use a full checkout. Missing evidence or a
changed baseline fails validation. Fix the reported title before publishing.
Do not rewrite shared history without separate authorization.

Existing commit IDs in [the frozen list](../../scripts/commit-history.txt)
are exempt. For a historical cherry-pick use `git cherry-pick -x` and retain
the exact title and one full source marker. Only a nonempty, single-parent
change with identical paths, modes and before/after blob IDs qualifies.
Use a conventional title if any proof is missing, if the change was adapted,
or if an equivalent patch touched a file with a different starting blob.
A merge cannot claim this exception.

Hooks can be bypassed or disabled. GitHub checks after a push lands.
Other clones need their own installation. See [ADR-0409](../decisions/ADR-0409-commit-titles.md).
