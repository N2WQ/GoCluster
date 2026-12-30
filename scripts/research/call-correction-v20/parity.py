"""Compares the finished program with the tested trial, row by row.

usage: python parity.py NEW_ARMS_DIR TRIAL_ARMS_DIR OUT.json DAY...
NEW_ARMS_DIR holds `on` (shipped settings) and `off` (switch false, old CW file).
TRIAL_ARMS_DIR holds `ga` (the tested version) and `s` (today). Rows are matched
by row number, because rows of held spots are written in a different order.
"""
import collections, json, pathlib, re, sys
new, trial, out = map(pathlib.Path, sys.argv[1:4]); ORD = re.compile(rb'"ord":(\d+)')
INPUTS = ('fcc', 'ised', 'allowlist')
PINNED = ('data/cty/cty.plist', 'data/rbn/priors/confusion_model.json', 'data/rbn/priors/spotter_reliability_rtty.txt')
GENERAL = 'data/rbn/priors/spotter_reliability.txt'
def rows(arms, arm, day):
    with open(arms / arm / 'rbn_replay' / day / 'per_spot.jsonl', 'rb') as f:
        for l in f:
            m = ORD.search(l); yield int(m[1]) if m else -1, l
def manifest(arms, arm, day):
    return json.load(open(arms / arm / 'rbn_replay' / day / 'manifest.json'))
def differ(a, b):
    """Rows of a and b that differ or are missing, by mode; holds only rows still waiting for their match."""
    left, right, c = {}, {}, collections.Counter()
    ia, ib = iter(a), iter(b)
    while True:
        x, y = next(ia, None), next(ib, None)
        if x is None and y is None: break
        for item, mine, other in ((x, left, right), (y, right, left)):
            if item is None: continue
            k, l = item
            mode = 'CW' if b'"mode":"CW"' in l else 'other'
            if mine is left: c[mode + ' rows'] += 1
            if k in other: c[mode + ' differ'] += other.pop(k) != l
            else: assert k not in mine, k; mine[k] = l
    for l in (*left.values(), *right.values()): c['CW differ' if b'"mode":"CW"' in l else 'other differ'] += 1
    return dict(c)
def cw(rows): return (r for r in rows if b'"mode":"CW"' in r[1])
def other(rows): return (r for r in rows if b'"mode":"CW"' not in r[1])
result, bad = {}, 0
for day in sys.argv[4:]:
    M = {k: manifest(*k, day) for k in ((new, 'on'), (new, 'off'), (trial, 'ga'), (trial, 's'))}
    pins = {json.dumps([m['input_zip_meta']['sha256']] + [m['license_inputs'][i]['sha256'] for i in INPUTS]
                       + [m['input_hashes']['assets_sha256'][a] for a in PINNED]) for m in M.values()}
    assert len(pins) == 1, (day, pins)
    # The trial arm also replaced the general table; the finished program must not.
    assert len({M[k]['input_hashes']['assets_sha256'][GENERAL] for k in ((new, 'on'), (new, 'off'), (trial, 's'))}) == 1, day
    d = {'on = tested, CW': differ(cw(rows(new, 'on', day)), cw(rows(trial, 'ga', day))),
         'on = today, other modes': differ(other(rows(new, 'on', day)), other(rows(trial, 's', day))),
         'off = today, all': differ(rows(new, 'off', day), rows(trial, 's', day)),
         'kept': M[new, 'on']['cw_retention']['retained'].get('cw_established_call_retained', 0),
         'kept in trial': M[trial, 'ga']['cw_retention']['retained'].get('cw_established_call_retained', 0),
         'drops': M[new, 'on']['results']['drops'],
         'evidence lost': M[new, 'on']['results']['ab_metrics']['resolver']['evidence_loss_selections'],
         'source': [M[new, a]['cw_retention'].get('established_call') for a in ('on', 'off')]}
    n = sum(v for x in d.values() if isinstance(x, dict) for k, v in x.items() if k.endswith('differ')) + (d['kept'] != d['kept in trial']) + any(d['drops'].values()) + (d['source'] != ['config', None])
    bad += n; result[day] = d; print(day, 'MATCH' if not n else 'DIFFERENT', json.dumps(d), flush=True)
out.write_text(json.dumps(result, indent=1) + '\n')
sys.exit(bad != 0)
