"""The ordinary-day rule "on the air", as fixed in the approved plan (see README.md).

Reports are (time in seconds, frequency in hundredths of a kHz, skimmer, call).
"""
import collections, json, os
_L = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'limits.json')))['rule']
SKIMMERS, TIMES = _L['skimmers_min'], _L['times_look_alike']
NEAR = 50  # 0.5 kHz

def within_two(a, b):
    """True if at most two letters were added, missing or changed."""
    if abs(len(a)-len(b)) > 2: return False
    p = list(range(len(b)+1))
    for i, x in enumerate(a, 1):
        c = [i]
        for j, y in enumerate(b, 1): c.append(min(p[j]+1, c[-1]+1, p[j-1]+(x != y)))
        p = c
    return p[-1] <= 2
_seen = {}
def alike(a, b):
    k = (a, b) if a < b else (b, a)
    if k not in _seen: _seen[k] = a in b or b in a or within_two(a, b)
    return _seen[k]
def places(reports):
    """Yields (10-minute block, MHz, call, lowest, highest, skimmers, skimmers of the best look-alike beside it)."""
    cells = collections.defaultdict(lambda: collections.defaultdict(list))
    for t, x, de, c in reports: cells[t//600, x//100000][c].append((x, de.split('-')[0]))
    for (block, mhz), calls in cells.items():
        found = []
        for c, r in calls.items():
            r.sort(); lo = hi = r[0][0]; who = set()
            for x, de in r:
                if x-hi > NEAR: found.append((lo, hi, c, len(who))); lo, who = x, set()
                hi = x; who.add(de)
            found.append((lo, hi, c, len(who)))
        found.sort()
        for lo, hi, c, n in found:
            rival = 0
            if n > 1:  # A place with one skimmer is never used, so its rival is not needed.
                for lo2, hi2, c2, n2 in found:
                    if lo2 > hi+NEAR: break
                    if hi2 >= lo-NEAR and c2 != c and n2 > rival and alike(c, c2): rival = n2
            yield block, mhz, c, lo, hi, n, rival
def held(found, skimmers=SKIMMERS):
    """Maps each call to the places it held: (hour, MHz, lowest, highest)."""
    out = collections.defaultdict(list)
    for block, mhz, c, lo, hi, n, rival in found:
        if n >= skimmers and n >= TIMES*rival: out[c].append((block//6, mhz, lo, hi))
    return out
def held_here(H, call, t, x):
    return any(h == t//3600 and m == x//100000 and lo-NEAR <= x <= hi+NEAR for h, m, lo, hi in H.get(call, ()))
def verdict(reported, new, reported_here, new_here, held_today, logged):
    """'wrong', 'good' or 'not judged'. held_today: calls that held a place that UTC day. logged: calls real by contest logs."""
    if reported_here: return 'wrong'
    real = reported in held_today or reported in logged
    if not alike(reported, new): return 'wrong' if real else 'not judged'
    if new_here and reported not in held_today: return 'good'
    if real and not (new in held_today or new in logged): return 'wrong'
    return 'not judged'
def episodes(renames, H, logged):
    """renames: (time, order, frequency, reported, new). Returns {(reported, new, hour): verdict}."""
    seen = {}
    for t, _, x, r, o in renames:
        e = seen.setdefault((r, o, t//3600), [False, False])
        e[0] = e[0] or held_here(H, r, t, x); e[1] = e[1] or held_here(H, o, t, x)
    return {k: verdict(k[0], k[1], *e, H, logged) for k, e in seen.items()}
