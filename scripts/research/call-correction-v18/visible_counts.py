"""Counts what a telnet user on the default lane would see, for any number of
replay arms against one base arm, using the feed simulator's output.

usage: python -I visible_counts.py LOG_DIR DAY1,DAY2 NAME=ARM_DIR=FEED_PREFIX ...
The first NAME is the base. ARM_DIR holds rbn_replay/DAY/per_spot.jsonl and
FEED_PREFIX_SETTING.txt comes from feed_sim. Prints JSON.

Labels follow cmd/callcorr_truth/README.md and are worked out here, apart from
the scorer, with the code of ../call-correction-v17/independent_rescore.py.
Only spots that some arm changes or drops, or whose reported call no log
confirms, need a label. A changed spot is found by comparing the arms' own
rows, so no trial mark is needed.
"""
import bisect, calendar, collections, json, math, multiprocessing, os, re, sys
SETTINGS = ('hiding_0', 'hiding_1', 'nohiding_0', 'nohiding_1')
GENUINE = ('L1', 'L2', 'L2own')
BANDS = [('160m',1800,2000),('80m',3500,4000),('40m',7000,7300),('20m',14000,14350),('15m',21000,21450),('10m',28000,29700),('30m',10100,10150),('17m',18068,18168),('12m',24890,24990),('60m',5330,5410),('6m',50000,54000)]
EDGE = {1800,3500,7000,14000,21000,28000}
def band(f): return next((b for b, lo, hi in BANDS if lo <= f <= hi), None)
def tenths(f): return math.floor(f*10+.5)  # Halves away from zero, as the scorer does.
def lmed(v): v = sorted(v); return v[(len(v)-1)//2]
def lev(a, b):
    p = list(range(len(b)+1))
    for i, x in enumerate(a, 1):
        c = [i]
        for j, y in enumerate(b, 1): c.append(min(p[j]+1, c[-1]+1, p[j-1]+(x != y)))
        p = c
    return p[-1]

class Logs:
    def __init__(self, folder):
        loggers, worked, self.qs, self.segs, self.calls = set(), collections.Counter(), collections.defaultdict(list), [], []
        for fn in sorted(os.listdir(folder)):
            call, Q = None, []
            for l in open(os.path.join(folder, fn), encoding='latin-1'):
                u = l.strip().upper()
                if u.startswith('CALLSIGN:'): call = u[9:].strip()
                elif u.startswith('QSO:'):
                    f = u.split()
                    if len(f) < 9 or f[2] != 'CW': continue
                    try: fr = float(f[1]); y, m, d = map(int, f[3].split('-')); t = calendar.timegm((y, m, d, int(f[4][:2]), int(f[4][2:]), 0))
                    except Exception: continue
                    b = band(fr)
                    if b: Q.append((t, tenths(fr), f[8], b, f[-1] if len(f) >= 12 and f[-1] in ('0', '1') else '0', fr))
            if not Q or not call: continue
            loggers.add(call)
            for w in {q[2] for q in Q}: worked[w] += 1
            edge = sum(round(q[5]) in EDGE for q in Q)
            by_band = collections.defaultdict(list)
            for q in Q: by_band[q[3]].append(q[5])
            if len(Q) >= 10 and (edge/len(Q) >= .5 or not any(max(x)-min(x) > .01 for x in by_band.values())): continue
            i = len(self.calls); self.calls.append(call); parts = collections.defaultdict(list)
            for q in Q:
                if round(q[5]) not in EDGE: self.qs[call, q[3]].append(q[:3]); parts[q[3], q[4]].append(q)
            for (b, _), L in parts.items():
                L.sort(key=lambda q: q[0]); s = 0
                while s < len(L):
                    e = s
                    while e+1 < len(L) and L[e+1][0]-L[e][0] <= 600 and abs(L[e+1][1]-L[s][1]) <= 10: e += 1
                    if e-s+1 >= 5: self.segs.append(dict(call=call, band=b, t0=L[s][0], t1=L[e][0]+60, lf=lmed([q[1] for q in L[s:e+1]]), log=i, fs=None))
                    s = e+1
        for v in self.qs.values(): v.sort()
        self.real = lambda c: c in loggers or worked[c] >= 3
        self.runs = collections.defaultdict(list)
        for s in self.segs: self.runs[s['call'], s['band']].append(s)
        self.first_log = {}
        for i, c in enumerate(self.calls): self.first_log.setdefault(c, i)
    def place(self, own):
        """Finds each run's spotted frequency and the logs whose clock is off."""
        for v in own.values(): v.sort()
        for s in self.segs:
            z = [x for t, x in own[s['call'], s['band']] if s['t0'] <= t < s['t1'] and -10 <= x-s['lf'] <= 15]
            if len(z) >= 3: s['fs'] = lmed(z)
        per = collections.defaultdict(list)
        for v in self.runs.values():
            for s in v:
                if s['fs'] is None: continue
                before = max((o['t1'] for o in v if o is not s and o['t1'] <= s['t0']), default=0)
                near = [t for t, x in own[s['call'], s['band']] if abs(x-s['fs']) <= 2]
                i = bisect.bisect_left(near, max(s['t0']-1800, before))
                if i < len(near) and near[i] <= s['t0']+1800 and not (i > 0 and near[i-1] >= near[i]-1800): per[s['log']].append(s['t0']+30-near[i])
        med = {i: lmed(v) for i, v in per.items() if len(v) >= 3}; typical = lmed(list(med.values())) if med else 0
        self.bad = {i for i, m in med.items() if abs(m-typical) > 120}
        self.at = collections.defaultdict(list)
        for s in self.segs:
            if s['fs'] is None or s['log'] in self.bad: continue
            for k in range(s['t0']//600, (s['t1']-1)//600+1):
                for x in range(s['fs']-2, s['fs']+3): self.at[s['band'], k, x].append(s)
    def worked_near(self, call, b, lo, hi):
        v = self.qs.get((call, b), []); i = bisect.bisect_left(v, (lo,))
        while i < len(v) and v[i][0] <= hi: yield v[i]; i += 1
    def label(self, raw, b, x, t):
        """Returns the label and the call that was really there."""
        if any(s['log'] not in self.bad and s['t0'] <= t < s['t1'] and -10 <= x-s['lf'] <= 15 for s in self.runs.get((raw, b), ())): return 'L1', raw
        N = [s for s in self.at.get((b, t//600, x), ()) if s['t0'] <= t < s['t1']]
        if any(s['call'] != raw and any(q[2] == raw for q in self.worked_near(s['call'], b, t-239, t+180)) for s in N): return 'L2', raw
        i = self.first_log.get(raw)
        if i is not None and i not in self.bad and any(abs(q[1]-x) <= 10 for q in self.worked_near(raw, b, t-60, t+120)): return 'L2own', raw
        if len(N) != 1 or N[0]['call'] == raw: return None, None
        runner = N[0]['call']; d = lev(raw, runner)
        if not self.real(raw): return ('L3' if d <= 1 or raw in runner or runner in raw else 'L3b' if d == 2 else 'garbage'), runner
        if d > 2 and not any(lev(raw, q[2]) <= 2 for q in self.worked_near(runner, b, t-180, t+180)): return 'L4', runner
        return None, None

KEYS = re.compile(rb'"(ord|t|f)":([-\d.]+)|"(raw|out|term|mode)":"([^"\\]*)"|"beacon":(true)')
def rows(arm, day):
    footer = False
    for l in open(f'{arm}/rbn_replay/{day}/per_spot.jsonl', 'rb'):
        footer = footer or b'"footer":true' in l
        if b'"mode":"CW"' not in l: continue
        r = {}
        for a, n, b, s, beacon in KEYS.findall(l): r[a or b or b'beacon'] = n or s or beacon
        if b'beacon' not in r and b'ord' in r: yield int(r[b'ord']), int(r[b't']), float(r[b'f']), r[b'raw'].decode(), r[b'out'].decode(), r[b'term'] == b'output'
    assert footer, (arm, day, 'incomplete replay output')

def changed(job):
    """One arm and day: decisions that differ from the plain reported call, and a
    checksum of the input. Arms hold different rows, so they write them in
    different order; the checksum must not depend on it."""
    arm, day = job; out, check, n = {}, 0, 0
    for o, t, f, raw, call, shown in rows(arm, day):
        n += 1; check = check+hash((o, t, f, int.from_bytes(raw.encode(), 'big'))) & (1 << 64)-1
        if call != raw or not shown: out[o] = (call, shown)
    return out, (check, n)

def feed(path, days, labeled, decisions):
    """Yields each delivered spot. Refuses a file that is incomplete, repeats a spot or belongs to another arm."""
    seen, ended = [set() for _ in days], None
    for l in open(path):
        assert ended is None, (path, 'text after the end line')
        a, b, *rest = l.split()
        if a == 'end': ended = int(b); continue
        i, o, (call,) = int(a), int(b), rest
        assert o not in seen[i], (path, i, o, 'delivered twice'); seen[i].add(o)
        want = decisions[i].get(o) or ((labeled[i][o][0], True) if o in labeled[i] else None)
        assert want is None or want == (call, True), (path, i, o, call, want, 'not what this arm shows')
        yield i, o, call
    assert ended == sum(map(len, seen)), (path, ended, 'incomplete feed')
    assert all(seen), (path, 'a day is missing')

def main():
    logs, days = Logs(sys.argv[1]), sys.argv[2].split(',')
    arms = [a.split('=') for a in sys.argv[3:]]; base = arms[0][1]
    with multiprocessing.Pool(min(6, len(arms)*len(days))) as pool:
        got = pool.map(changed, [(arm, d) for _, arm, _ in arms for d in days], chunksize=1)
    arm_rows = {name: got[k*len(days):(k+1)*len(days)] for k, (name, _, _) in enumerate(arms)}
    for name, parts in arm_rows.items():
        assert [p[1] for p in parts] == [p[1] for p in arm_rows[arms[0][0]]], (name, 'arms saw different input')
    keep, own, labels, spots = [{} for _ in days], collections.defaultdict(list), [{} for _ in days], 0
    for i, d in enumerate(days):
        moved = set().union(*(arm_rows[n][i][0] for n, _, _ in arms))
        for o, t, f, raw, _, _ in rows(base, d):
            spots += 1; b, x = band(f), tenths(f)
            if (raw, b) in logs.runs: own[raw, b].append((t, x))
            if o in moved or not logs.real(raw): keep[i][o] = (raw, b, x, t)
    logs.place(own)
    for i in range(len(days)):
        for o, (raw, b, x, t) in keep[i].items():
            lab, truth = logs.label(raw, b, x, t)
            if lab: labels[i][o] = (lab, truth, raw)
    out = {'days': days, 'cw_spots': spots, 'arms': {}}
    for name, _, prefix in arms:
        c = collections.Counter()
        for i in range(len(days)):
            part = arm_rows[name][i][0]
            for o, (lab, truth, raw) in labels[i].items():
                call, shown = part.get(o, (raw, True))
                c[lab, 'hidden' if not shown else 'unchanged' if call == raw else 'right' if call == truth else 'wrong'] += 1
        total = lambda labs, what: sum(c[l, w] for l in labs for w in what)
        near = total(['L3'], ['hidden', 'unchanged', 'right', 'wrong'])
        res = {'decisions': {'genuine_renamed': total(GENUINE, ['wrong']), 'genuine_hidden': total(GENUINE, ['hidden']), 'near_busts': near, 'near_busts_fixed': c['L3', 'right'],
               'two_letter_busts': total(['L3b'], ['hidden', 'unchanged', 'right', 'wrong']), 'two_letter_fixed': c['L3b', 'right'], 'other_confirmed_renamed': total(['L4'], ['right', 'wrong'])}, 'visible': {}}
        for setting in SETTINGS:
            v = collections.Counter()
            for i, o, call in feed(f'{prefix}_{setting}.txt', days, keep, [p[0] for p in arm_rows[name]]):
                g = labels[i].get(o)
                if not g: continue
                lab, truth, _ = g
                if lab in GENUINE: v['genuine_renamed'] += call != truth
                elif lab in ('L3', 'L3b'): v[{'L3': 'near_busts', 'L3b': 'two_letter_busts'}[lab]] += call != truth
                elif lab == 'L4': v['other_confirmed_renamed'] += call != g[2]
            res['visible'][setting] = dict(sorted(v.items()))
        out['arms'][name] = res
    json.dump(out, sys.stdout, indent=1); print()
if __name__ == '__main__': main()
