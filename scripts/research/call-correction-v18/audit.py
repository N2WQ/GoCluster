"""Lists what the established-call guard kept, for reading by eye. No pass mark.

usage: python -I audit.py ARM_DIR SHIPPED_DIR DAY[,DAY] LOG_DIR[,LOG_DIR] OUT.csv
Use the arm that has only the guard. The refused call is then the one the
shipped arm gave the same spot. Where a row names it itself, the two must agree.
Writes a fixed random sample of 100 kept episodes (reported call, refused call,
UTC hour) where the logs prove both calls real, and every kept episode whose
reported call is in no log. "shown_nearby" means at least two other skimmers had
the reported call shown as verified within 0.5 kHz in the 10 minutes before.
"""
import collections, csv, json, multiprocessing, os, random, sys

def log_calls(d):
    loggers, worked = set(), collections.Counter()
    for fn in sorted(os.listdir(d)):
        call, w = None, set()
        for l in open(os.path.join(d, fn), encoding='latin-1'):
            f = l.strip().upper().split()
            if len(f) > 1 and f[0] == 'CALLSIGN:': call = f[1]
            elif len(f) >= 9 and f[0] == 'QSO:' and f[2] == 'CW': w.add(f[8])
        if call and w: loggers.add(call); worked.update(w)
    return loggers | {c for c, n in worked.items() if n >= 3}, loggers | set(worked)

def kept_calls(job):
    arm, shipped, day = job; episodes, given, named = {}, {}, 0
    footer = False
    for l in open(f'{shipped}/rbn_replay/{day}/per_spot.jsonl', 'rb'):
        footer = footer or b'"footer":true' in l
        if b'"mode":"CW"' in l and b'"applied":true' in l: r = json.loads(l); given[r['ord']] = (r['t'], r['de'], r['raw'], r['out'])
    assert footer, (day, 'incomplete shipped output')
    shown = collections.defaultdict(lambda: collections.deque(maxlen=400)); footer = False
    for l in open(f'{arm}/rbn_replay/{day}/per_spot.jsonl', 'rb'):
        footer = footer or b'"footer":true' in l
        kept = b'cw_established_call_retained' in l
        if b'"mode":"CW"' not in l or not (kept or b'"glyph":"V"' in l): continue
        r = json.loads(l); band = int(r['f']//1000)
        if kept:
            t, de, raw, refused = given[r['ord']]; assert (t, de, raw) == (r['t'], r['de'], r['raw']) and refused != raw, r
            if 'established_over' in r: named += 1; assert r['established_over'] == refused, (r, refused)
            others = {de for t, f, de in shown[r['raw'], band] if 0 <= r['t']-t <= 600 and abs(f-r['f']) <= .5 and de != r['de']}
            e = episodes.setdefault((day, r['t']//3600%24, r['raw'], refused), dict(spots=0, near=0, khz=r['f'])); e['spots'] += 1; e['near'] += len(others) >= 2
        if r.get('glyph') == 'V' and r['raw'] == r.get('out'): shown[r['raw'], band].append((r['t'], r['f'], r['de']))
    assert footer, (day, 'incomplete replay output')
    return episodes, named

if __name__ == '__main__':
    arm, shipped, days, dirs, out = sys.argv[1], sys.argv[2], sys.argv[3].split(','), sys.argv[4].split(','), sys.argv[5]
    with multiprocessing.Pool(min(7, len(days))) as pool:
        got = pool.map_async(kept_calls, [(arm, shipped, d) for d in days], 1); logs = pool.map(log_calls, dirs, 1); got = got.get()
    real, seen = set().union(*(x[0] for x in logs)), set().union(*(x[1] for x in logs))
    episodes = {k: v for e, _ in got for k, v in e.items()}
    kind = lambda e: 'both real' if e[2] in real and e[3] in real else 'reported call in no log' if e[2] not in seen else 'only refused call real' if e[3] in real else 'only reported call real' if e[2] in real else 'neither proven'
    kinds = collections.Counter(map(kind, episodes)); near = collections.Counter(kind(e) for e, v in episodes.items() if v['near'])
    both = sorted(e for e in episodes if kind(e) == 'both real'); sample = sorted(random.Random(20261229).sample(both, min(100, len(both))))
    with open(out, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f); w.writerow(['group', 'day', 'utc_hour', 'reported', 'refused', 'khz', 'spots', 'shown_nearby'])
        for group, rows in (('sample: both real', sample), ('all: reported call in no log', sorted(e for e in episodes if kind(e) == 'reported call in no log'))):
            for e in rows: v = episodes[e]; w.writerow([group, *e, v['khz'], v['spots'], 'yes' if v['near'] else 'no'])
    print(json.dumps({'days': days, 'rows_naming_the_refused_call': sum(n for _, n in got), 'kept_spots': sum(v['spots'] for v in episodes.values()), 'kept_episodes': len(episodes), 'by_kind': {k: {'episodes': n, 'shown_nearby': near[k]} for k, n in sorted(kinds.items())}, 'sampled': len(sample)}, indent=1))
