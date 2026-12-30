"""Writes the trial skimmer score tables of change A.

usage: python make_scores.py CACHE_DIR SHIPPED_PRIORS_DIR OUT_DIR
CACHE_DIR is the retrain's per-day cache (read only). A score is
exact / (exact + one-letter misses) over CW spots, without the CQ WW CW 2025
weekend, which the trial keeps unseen. Skimmers with under 1,000 CW spots
outside that weekend are left out of both tables, so they count fully.
"""
import collections, json, pathlib, pickle, sys
cache, shipped, out = map(pathlib.Path, sys.argv[1:4])
HELD_OUT = {'20251129', '20251130'}; MIN_SPOTS = 1000
kept, held = collections.Counter(), collections.Counter()
days = sorted(cache.glob('*-base.pkl'))
for path in days:
    into = held if path.name[:8] in HELD_OUT else kept
    for (kind, group, skimmer, field), n in pickle.loads(path.read_bytes())[2].items():
        if kind == 'mode' and group == 'CW':
            into[skimmer, field] += n
seen = {p.name[:8] for p in days}
assert HELD_OUT <= seen and len(days) == 104, len(days)
table = lambda name: [(a, float(b)) for a, b in (l.split()[:2] for l in open(shipped / name) if l.strip() and l[0] != '#')]
cw, fallback = table('spotter_reliability_cw.txt'), table('spotter_reliability.txt')
# The cache must be the one behind the shipped table: shipped scores are exact / total.
for s, w in cw:
    n = kept[s, 'total'] + held[s, 'total']
    assert n and abs((kept[s, 'exact_matches'] + held[s, 'exact_matches']) / n - w) < 1e-4, s
def score(s):
    e, c = kept[s, 'exact_matches'], kept[s, 'close_matches']
    return e / (e + c) if kept[s, 'total'] >= MIN_SPOTS and e + c else None
out.mkdir(parents=True, exist_ok=True)
summary = {'cache_days': len(days), 'held_out_days': sorted(HELD_OUT)}
for name, rows in (('spotter_reliability_cw.txt', cw), ('spotter_reliability.txt', fallback)):
    new = [(s, score(s)) for s, _ in rows]
    with open(out / name, 'w', newline='\n') as f:
        f.write('# Trial CW skimmer scores: exact / (exact + one-letter misses), CW spots only\n'
                '# Without 2025-11-29 and 2025-11-30; skimmers under 1,000 CW spots are left out\n')
        f.writelines(f'{s} {v:.4f}\n' for s, v in new if v is not None)
    low = lambda v: v is not None and round(v * 1000) < 950
    summary[name] = {'listed_before': len(rows), 'listed': sum(v is not None for _, v in new), 'left_out': [s for s, v in new if v is None],
                     'ignored_before': sum(low(w) for _, w in rows), 'ignored': {s: round(v, 4) for s, v in new if low(v)}}
(out / 'summary.json').write_text(json.dumps(summary, indent=1) + '\n')
print(json.dumps(summary, indent=1))
