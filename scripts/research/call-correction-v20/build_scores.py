"""Writes the shipped CW skimmer score file from the tested trial tables, or checks it.

usage: python build_scores.py TRIAL_PRIORS_DIR PRIORS_DIR [--check]
TRIAL_PRIORS_DIR is the output of call-correction-v18/make_scores.py.
PRIORS_DIR is data/rbn/priors. The trial replaced the CW and the general table.
This file reproduces its CW lookups while the general table stays as it is:
every skimmer of the general and old CW tables is listed, and one the trial
left out gets 1.0000, which is what a missing score means.
"""
import pathlib, sys
trial, priors = map(pathlib.Path, sys.argv[1:3]); OUT = priors / 'spotter_reliability_cw_near_miss.txt'
HEADER = '''# Spotter reliability weights for CW: right copies / (right copies + one-letter misses)
# Built by scripts/research/call-correction-v20 from 102 RBN days, 2025-11-02 to 2026-11-14 (ADR-0466)
# 1.0000 is also used for skimmers with fewer than 1000 CW spots, which have no score
# Use only together with call_correction.cw_established_call_enabled: true
# The regular retrain writes spotter_reliability_cw.txt with a different formula, not this file
# Format: SKIMMER RELIABILITY
'''
def table(path):
    rows = [l.split()[:2] for l in open(path, encoding='ascii') if l.strip() and l[0] != '#']
    assert len({s for s, _ in rows}) == len(rows), path
    return rows
def lookup(cw, general, name):
    # spot/reliability.go: exact name in the CW table, then the general one, then both without -#.
    for key in (name, name.removesuffix('-#')):
        for t in (cw, general):
            if key in t:
                return t[key]
    return 1.0
old_cw, general, new, new_general = (table(d / n) for d, n in (
    (priors, 'spotter_reliability_cw.txt'), (priors, 'spotter_reliability.txt'),
    (trial, 'spotter_reliability_cw.txt'), (trial, 'spotter_reliability.txt')))
if '--check' not in sys.argv:
    listed = {s for s, _ in new}
    rest = sorted({s for s, _ in old_cw + general} - listed)
    OUT.write_text(HEADER + ''.join(f'{s} {v}\n' for s, v in new + [[s, '1.0000'] for s in rest]), encoding='ascii', newline='\n')
shipped = table(OUT)
D = lambda rows: {s: float(v) for s, v in rows}
names = {s for t in (old_cw, general, new, new_general, shipped, table(priors / 'spotter_reliability_rtty.txt')) for s, _ in t}
names |= {n + '-#' for n in names} | {'ZZ9ZZ'}
bad = [n for n in names if lookup(D(shipped), D(general), n) != lookup(D(new), D(new_general), n)]
assert not bad, bad[:5]
low = lambda t, g: sum(round(lookup(t, g, s) * 1000) < 950 for s, _ in shipped)
print(f'{len(shipped)} skimmers; {len(names)} CW lookups equal the trial; under 0.95: {low(D(old_cw), D(general))} before, {low(D(shipped), D(general))} now')
