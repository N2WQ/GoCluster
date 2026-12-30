"""Second count of the ordinary-day measures, written from the approved
definitions rather than from the scorer, and compared with the scorer's report.

usage: python -I recount_quiet.py ARMS_DIR SCORES NAME LOG_DIR[,LOG_DIR] DAY[,DAY] ARM...
A call is real if it submitted a log, or stands in at least 3 logs, of one of
the contests. An episode is one reported call, one new call and one UTC hour.
"""
import json, multiprocessing, os, sys
FIELDS = ('good', 'wrong', 'both_real', 'neither_real')

def real_calls(d):
    owners, worked = set(), {}
    for name in sorted(os.listdir(d)):
        owner, met = '', set()
        with open(os.path.join(d, name), encoding='latin-1') as f:
            for line in f:
                line = line.upper()
                if line.startswith('CALLSIGN:'):
                    rest = line[9:].split(); owner = rest[0] if rest else ''
                elif line.startswith('QSO:'):
                    p = line[4:].split()
                    if len(p) >= 8 and p[1] == 'CW': met.add(p[7])
        if owner and met:
            owners.add(owner)
            for c in met: worked[c] = worked.get(c, 0)+1
    return owners | {c for c, n in worked.items() if n >= 3}

def renames(job):
    path, found, complete = job, set(), False
    with open(path, 'rb') as f:
        for line in f:
            if b'"footer":true' in line: complete = True; continue
            if b'"mode":"CW"' not in line: continue
            r = json.loads(line)
            if r.get('applied') and r['out'] != r['raw']: found.add((r['raw'], r['out'], r['t']//3600))
    assert complete, path+' is incomplete'
    return found

if __name__ == '__main__':
    arms_dir, scores, name, dirs, days, arms = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4].split(','), sys.argv[5].split(','), sys.argv[6:]
    paths = [f'{arms_dir}/{a}/rbn_replay/{d}/per_spot.jsonl' for a in ['s']+arms for d in days]
    with multiprocessing.Pool(min(10, len(paths)+len(dirs))) as pool:
        got = pool.map_async(renames, paths, 1); real = set().union(*pool.map(real_calls, dirs, 1)); got = got.get()
    eps = {a: set().union(*got[i*len(days):(i+1)*len(days)]) for i, a in enumerate(['s']+arms)}
    def tally(e):
        n = dict.fromkeys(FIELDS, 0)
        for a, b, _ in e: n['both_real' if a in real and b in real else 'wrong' if a in real else 'good' if b in real else 'neither_real'] += 1
        return n
    ok = True
    for a in arms:
        base, trial = tally(eps['s']), tally(eps[a]); lost = sum(x not in real and y in real for x, y, _ in eps['s']-eps[a])
        want = json.load(open(f'{scores}/{name}_{a}/paired.json'))[0]['episodes']
        same = all(base[f] == want['base'][f] and trial[f] == want['trial'][f] for f in FIELDS) and lost == want['lost_good']; ok &= same
        print(a, 'MATCH' if same else 'DIFFERS', 'shipped', base, 'trial', trial, 'lost', lost)
    sys.exit(0 if ok else 1)
