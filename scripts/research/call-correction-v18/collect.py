"""Gathers the scorer's reports, visible counts, rule outcomes and fingerprints.

usage: python -I collect.py WORK_DIR CONTEST[,CONTEST] OUT.json ARM...
WORK_DIR holds score/, logs/, bin/, the pinned input lists and the arms.
"""
import hashlib, json, os, sys
work, contests, out, arms = sys.argv[1], sys.argv[2].split(','), sys.argv[3], sys.argv[4:]
here = os.path.dirname(os.path.abspath(__file__))
sha = lambda p: hashlib.sha256(open(p, 'rb').read()).hexdigest()
text = lambda p: open(p, encoding='utf-8').read().splitlines()
load = lambda p: json.load(open(p, encoding='utf-8'))
res = {'contests': {}, 'ordinary_days': {}, 'judge': {}}
for c in contests:
    res['contests'][c] = {'visible': {a: v for a, v in load(f'{work}/score/visible_{c}.json')['arms'].items()}, 'arms': {}}
    for a in arms:
        r = load(f'{work}/score/{c}_{a}/paired.json')[0]
        new, gone = r.get('extra_renames_shown_by_tier') or {}, r.get('removed_renames_shown_by_tier') or {}
        res['contests'][c]['arms'][a] = {
            'metrics': [m for m in r['metrics'] if m['band'] == 'all'], 'genuine_rename_ratio': r['genuine_rename_ratio'],
            'renames_added': {'total': sum(new.values()), 'logs_cannot_judge': new.get('unlabeled', 0)+new.get('garbage', 0), 'by_label': new},
            'renames_removed': {'total': sum(gone.values()), 'logs_cannot_judge': gone.get('unlabeled', 0)+gone.get('garbage', 0), 'by_label': gone}}
for a in arms: res['ordinary_days'][a] = load(f'{work}/score/quiet_{a}/paired.json')[0]['episodes']
for f in sorted(os.listdir(f'{work}/logs')):
    if f.startswith('judge_'): res['judge'][f[6:-4]] = text(f'{work}/logs/{f}')
res['audit'] = load(f'{work}/logs/audit.json')
res['fingerprints'] = {'programs': {f: sha(f'{work}/bin/{f}') for f in sorted(os.listdir(f'{work}/bin'))},
                       'inputs': text(f'{work}/../v17/pinned.sha256'), 'corrected_scores': text(f'{work}/pinned-a.sha256'),
                       'study_files': {f: sha(os.path.join(here, f)) for f in sorted(os.listdir(here)) if f not in ('README.md', os.path.basename(out)) and os.path.isfile(os.path.join(here, f))}}
json.dump(res, open(out, 'w', encoding='utf-8', newline='\n'), indent=1); print(os.path.getsize(out), 'bytes')
