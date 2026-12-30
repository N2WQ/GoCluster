"""Counts for the rule checks, F8 and the ordinary-day limits. Applies no limit.

usage: python -I count.py ARMS_DIR LOGS_DIR DATA_DIR OUT.json CONTESTS QUIET ARM...
CONTESTS  name:LOG_FOLDER:DAY,DAY:OTHER_LOGS,OTHER_LOGS joined by "/"
QUIET     DAY,DAY:LOG_FOLDER,LOG_FOLDER
DATA_DIR holds fcc/fcc_uls.db and ised/ised.db. Every ARM is compared with "s".
"""
import collections, importlib.util, json, multiprocessing, os, random, re, sqlite3, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import rule
_s = importlib.util.spec_from_file_location('visible_counts', os.path.join(HERE, '..', 'call-correction-v18', 'visible_counts.py'))
labels = importlib.util.module_from_spec(_s); _s.loader.exec_module(labels)
KEYS = re.compile(rb'"(ord|t|f)":([-\d.]+)|"(raw|out|de)":"([^"\\]*)"|"(applied)":(true)')
DRAWS, SEED = 1000, 20261230
US = re.compile(r'^(A[A-L]|K[A-Z]?|N[A-Z]?|W[A-Z]?)\d[A-Z]{2,3}$'); CA = re.compile(r'^(VA|VE|VO|VY)\d[A-Z]{2,3}$')

def read(path):
    """Yields (ord, t, hundredths of a kHz, reported call, new call or None, skimmer, kHz) of each CW row not marked beacon."""
    footer = False
    for l in open(path, 'rb'):
        footer = footer or b'"footer":true' in l
        if b'"mode":"CW"' not in l or b'"beacon":true' in l or b'"ord":' not in l: continue
        d = {}
        for a, n, b, s, c, y in KEYS.findall(l): d[a or b or c] = n or s or y
        raw, out = d[b'raw'].decode(), d[b'out'].decode()
        f = float(d[b'f']); x = round(f*100); assert abs(f*100-x) < 1e-4, (path, f, 'finer than 0.01 kHz')
        yield int(d[b'ord']), int(d[b't']), x, raw, out if b'applied' in d and out != raw else None, d[b'de'].decode(), f
    assert footer, (path, 'incomplete replay output')
def one(job):
    """One arm and day: renames, and for today's method the places and the spots of logged runners."""
    arms, arm, day, runs = job; ren, raw, own = [], [], []
    for o, t, x, r, new, de, f in read(f'{arms}/{arm}/rbn_replay/{day}/per_spot.jsonl'):
        if new: ren.append((t, o, x, r, new, labels.band(f), labels.tenths(f)))
        if arm == 's':
            raw.append((t, x, de, r))
            if (r, labels.band(f)) in runs: own.append((r, labels.band(f), t, labels.tenths(f)))
    return sorted(ren), [p for p in rule.places(raw) if p[5] >= 2], own
def logged(folder):
    """Calls that sent a log, and in how many logs each call was worked."""
    sent, worked = set(), collections.Counter()
    for fn in sorted(os.listdir(folder)):
        owner, met = '', set()
        for l in open(os.path.join(folder, fn), encoding='latin-1'):
            l = l.upper()
            if l.startswith('CALLSIGN:'): p = l[9:].split(); owner = p[0] if p else ''
            elif l.startswith('QSO:'):
                p = l[4:].split()
                if len(p) >= 8 and p[1] == 'CW': met.add(p[7])
        if owner and met: sent.add(owner); worked.update(met)
    return sent | {c for c, n in worked.items() if n >= rule._L['logs_min']}
def kind(label, truth, new):
    if label is None: return None
    if label in labels.GENUINE: return 'truly wrong'
    if label == 'L4': return 'other station'
    if label in ('L3', 'L3b'): return 'truly right' if new == truth else 'wrong target'
    return 'right, farther off' if new == truth else 'garbage'  # More than two letters off, yet corrected to the logged runner.
def old_verdict(r, o, real): return 'good' if o in real and r not in real else 'wrong' if r in real and o not in real else 'not judged'
def table(counter): return {k: {a: {v: counter[k, a, v] for v in ('wrong', 'good', 'not judged')} for a in ('alike', 'unrelated')} for k in ('truly wrong', 'truly right', 'other station', 'right, farther off', 'wrong target', 'garbage', None)}
def which(r, o): return 'alike' if rule.alike(r, o) else 'unrelated'

def contest(got, days, arms, logs, real):
    own = collections.defaultdict(list)
    for d in days:
        for r, b, t, x in got['s', d][2]: own[r, b].append((t, x))
    logs.place(own); out = {}
    H = {d: rule.held(got['s', d][1]) for d in days}
    for a in arms:
        c = collections.Counter()
        for d in days:
            ren = got[a, d][0]; first = {}
            for t, _, _, r, o, b, x in ren:  # In time order, so the first label found is the earliest report's.
                k = (r, o, t//3600)
                if k not in first:
                    what = kind(*logs.label(r, b, x, t), o)
                    if what: first[k] = what
            for k, v in rule.episodes([x[:5] for x in ren], H[d], real).items(): c[first.get(k), which(k[0], k[1]), v] += 1
        out[a] = table(c)
    return out
def catch(tables):
    """Share of truly wrong renames the rule calls wrong, by kind, over the given tables together."""
    r = {}
    for k in ('alike', 'unrelated'):
        n = sum(sum(t['truly wrong'][k].values()) for t in tables); w = sum(t['truly wrong'][k]['wrong'] for t in tables)
        r[k] = w/n if n else None
    return r
def fix(alike, unrelated, rate):
    """Wrong counts divided by the catch rates. None if a kind was never caught but occurs."""
    total = 0
    for n, k in ((alike, 'alike'), (unrelated, 'unrelated')):
        if n and not rate[k]: return None
        if n: total += n/rate[k]
    return total
def share(w, g): return w/(w+g) if w is not None and w+g else None
def quiet(got, days, arms, real, contests, active):
    H = {d: rule.held(got['s', d][1]) for d in days}; weak = {d: rule.held(got['s', d][1], 2) for d in days}
    E = {a: {} for a in arms}
    for a in arms:
        for d in days: E[a].update(rule.episodes([x[:5] for x in got[a, d][0]], H[d], real))
    day_of = {got_t[0]//86400: d for d in days for got_t in got['s', d][0][:1]}
    out = {}
    def tally(e):
        n = collections.Counter(); old = collections.Counter(old_verdict(r, o, real) for r, o, _ in e)
        for (r, o, _), v in e.items(): n[v] += 1; n[v, which(r, o)] += 1
        good = [k for k, v in e.items() if v == 'good']; lic = {r for (r, _, _), v in e.items() if v == 'wrong' and (US.match(r) or CA.match(r))}
        return {'good': n['good'], 'wrong': n['wrong'], 'wrong_alike': n['wrong', 'alike'], 'wrong_unrelated': n['wrong', 'unrelated'], 'not_judged': n['not judged'],
                'wrong_share': share(n['wrong'], n['good']), 'wrong_share_if_third_of_unjudged_wrong': share(n['wrong']+n['not judged']/3, n['good']+n['not judged']*2/3),
                'old_good': old['good'], 'old_wrong': old['wrong'], 'old_wrong_share': share(old['wrong'], old['good']),
                'good_with_reported_call_copied_elsewhere': sum(k[0] in weak[day_of[k[2]//24]] for k in good)/max(1, len(good)),
                'wrong_us_canadian_calls': len(lic), 'wrong_us_canadian_licensed': len(lic & active)}
    base = E['s']
    for a in arms:
        if a == 's': continue
        s, t = tally(base), tally(E[a]); rate = catch([c[x] for c in contests.values() for x in ('s', a)])
        for n in (s, t):
            n['corrected_wrong'] = fix(n['wrong_alike'], n['wrong_unrelated'], rate); n['corrected_share'] = share(n['corrected_wrong'], n['good'])
        good = [k for k, v in base.items() if v == 'good']; lost = sum(k not in E[a] for k in good)
        old = [k for k in base if old_verdict(k[0], k[1], real) == 'good']; old_lost = sum(k not in E[a] for k in old)
        gone, new = tally({k: v for k, v in base.items() if k not in E[a]}), tally({k: v for k, v in E[a].items() if k not in base})
        own = {x: catch([c[x] for c in contests.values()]) for x in ('s', a)}
        diff = lambda ra, rb: None if None in (p := (fix(new['wrong_alike'], new['wrong_unrelated'], rb), fix(gone['wrong_alike'], gone['wrong_unrelated'], ra))) else p[0]-p[1]
        by = collections.defaultdict(lambda: [0, 0, 0, 0])
        for i, x in ((0, 's'), (2, a)):
            for k, v in E[x].items():
                z = by[k[0]]
                if v != 'not judged': z[i+(v == 'wrong')] += 1
        rows = [by[c] for c in sorted(by)]; rng = random.Random(SEED); change = []
        for _ in range(DRAWS):
            q = [sum(z) for z in zip(*rng.choices(rows, k=len(rows)))]
            change.append((share(q[3], q[2]) or 0)-(share(q[1], q[0]) or 0))
        change.sort()
        out[a] = {'base': s, 'trial': t, 'catch_rate_together': rate, 'lost_good': lost, 'lost_good_share': lost/len(good), 'old_lost_good': old_lost, 'old_lost_good_share': old_lost/len(old),
                  'wrong_share_change': t['wrong_share']-s['wrong_share'], 'wrong_share_change_lo': change[int(.025*DRAWS)], 'wrong_share_change_hi': change[int(.975*DRAWS)-1],
                  'reported_calls': len(rows), 'corrected_change_of_differing_renames': diff(rate, rate), 'same_with_own_catch_rates': diff(own['s'], own[a])}
    return out

def main():
    arms_dir, logs_dir, data, dest, cons, q = sys.argv[1:7]; arms = ['s']+sys.argv[7:]
    cons = [c.split(':') for c in cons.split('/')]; qdays, qlogs = [x.split(',') for x in q.split(':')]
    active = set()
    for p, sql in (('fcc/fcc_uls.db', "SELECT call_sign FROM HD WHERE license_status='A'"), ('ised/ised.db', 'SELECT call_sign FROM CA')):
        db = sqlite3.connect(f'file:{data}/{p}?mode=ro', uri=True); active |= {(r[0] or '').strip().upper() for r in db.execute(sql)}; db.close()
    names = sorted({f for c in cons for f in c[3].split(',')} | set(qlogs))
    with multiprocessing.Pool(8) as pool:
        L = {c[1]: labels.Logs(f'{logs_dir}/{c[1]}') for c in cons}
        known = dict(zip(names, pool.map(logged, [f'{logs_dir}/{n}' for n in names], 1)))
        jobs = [(arms_dir, a, d, frozenset(L[c[1]].runs) if a == 's' else frozenset()) for c in cons for a in arms for d in c[2].split(',')]
        jobs += [(arms_dir, a, d, frozenset()) for a in arms for d in qdays]
        got = {(j[1], j[2]): r for j, r in zip(jobs, pool.map(one, jobs, 1))}
    union = lambda fs: set().union(*(known[f] for f in fs))
    C = {c[0]: contest(got, c[2].split(','), arms, L[c[1]], union(c[3].split(','))) for c in cons}
    res = {'contest_days': {c[0]: c[2].split(',') for c in cons}, 'ordinary_days': qdays, 'contests': {c: {a: {str(k): v for k, v in t.items()} for a, t in x.items()} for c, x in C.items()},
           'ordinary': quiet(got, qdays, arms, union(qlogs), C, active)}
    json.dump(res, open(dest, 'w', newline='\n'), indent=1); print('written', dest)
if __name__ == '__main__': main()
