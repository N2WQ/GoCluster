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

Run from the repository root using Python 3.10+ and Git. On Linux use
`python3` if needed. Windows fixtures use Git with `git hook run --to-stdin`.
The checker has no external Python dependencies.

```powershell
python -B scripts/commit_titles.py title "fix(filter): restore presets"
python -B scripts/commit_titles.py history HEAD
python -B scripts/test_commit_titles.py
python -B scripts/install_commit_titles.py install
python -B scripts/install_commit_titles.py status
```

Install once per clone while Git is idle. The installer places executable
launchers and a private copy of the checker and frozen history in the shared
Git hooks directory. Linked worktrees use that copy even on old branches.
Keep the installing Python interpreter available. Installation refuses
hooksPath overrides, conflicting hooks and unrecognized LFS wrappers.
The recognized Git LFS pre-push wrapper is saved. After validation LFS
receives the original arguments and complete input once. Its failure
blocks the push. Other hooks remain unchanged.

To roll back, run `python -B scripts/install_commit_titles.py remove`.
To refresh a changed checker, remove then install again from the reviewed
checkout. Never regenerate the history snapshot. Check status after changing
Git LFS, Git configuration or Python. If installation is interrupted or files
have changed, stop Git operations and inspect the shared hooks directory,
the `gocluster-titles/manifest.json` checksums and saved `original-pre-push`
before recovery. Preserve independent hook edits and restore the original
LFS hook before removing incomplete files.

## What gets checked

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
