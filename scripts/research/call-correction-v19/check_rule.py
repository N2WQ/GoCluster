"""Checks rule.py against answers worked out by hand. usage: python -I check_rule.py"""
import os, random, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rule
T0 = 1_700_006_400  # 00:00 UTC of a day; also the start of a 10-minute block and of an hour.
assert T0 % 86400 == 0
def rep(call, n, x=1402000, t=T0+60, first=0): return [(t, x, f'SK{first+i}', call) for i in range(n)]
def H(*parts): return rule.held(rule.places([r for p in parts for r in p]))
n = 0
def check(what, got, want):
    global n; n += 1
    if got != want: sys.exit(f'WRONG ANSWER: {what}: got {got}, want {want}')
# Look-alike
for a, b, want in (('K1ABC', 'K1ABC', True), ('K1ABC', 'K1ABD', True), ('K1ABC', 'K1ADD', True), ('K1ABC', 'K1DDD', False), ('K1ABC', 'K1A', True),
                   ('II2ZME', 'II2', True), ('TJ3T', 'YT3T', True), ('W1AW', 'DL1AWI', False), ('DL1ABCD', 'L1A', True), ('K1ABC', 'K1ABCXY', True), ('K1ABC', 'K1BCAXY', False)):
    check(f'{a} like {b}', (rule.alike(a, b), rule.alike(b, a)), (want, want))
# Skimmers needed, and one skimmer counted once
check('4 skimmers', 'K1ABC' in H(rep('K1ABC', 4)), False)
check('5 skimmers', 'K1ABC' in H(rep('K1ABC', 5)), True)
check('one skimmer with 5 SSIDs', 'K1ABC' in H([(T0, 1402000, f'SK1-{i}', 'K1ABC') for i in range(5)]), False)
check('4 skimmers, one also as SSID', 'K1ABC' in H(rep('K1ABC', 4), [(T0, 1402000, 'SK0-2', 'K1ABC')]), False)
# Against look-alikes
check('exactly twice', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 3)), True)
check('just under twice', 'K1ABC' in H(rep('K1ABC', 7), rep('K1ABD', 4)), False)
check('unrelated call beside it', 'K1ABC' in H(rep('K1ABC', 6), rep('DL9XYZ', 6)), True)
check('look-alike 0.5 kHz away', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 4, 1402050)), False)
check('look-alike 0.6 kHz away', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 4, 1402060)), True)
check('look-alike below, 0.5 kHz away', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 4, 1401950)), False)
check('look-alike in the next block', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 6, t=T0+600)), True)
check('two look-alikes are not added up', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 3), rep('K1ABE', 3)), True)
check('look-alike counted by its whole place', 'K1ABC' in H(rep('K1ABC', 6), rep('K1ABD', 2, 1402050), rep('K1ABD', 2, 1402100, first=5)), False)
# Joining reports into one place
check('joined at 0.5 kHz steps', H(rep('K1ABC', 3), rep('K1ABC', 2, 1402050, first=3))['K1ABC'], [(T0//3600, 14, 1402000, 1402050)])
check('apart at 0.51 kHz', 'K1ABC' in H(rep('K1ABC', 3), rep('K1ABC', 2, 1402051, first=3)), False)
check('apart at 0.6 kHz', 'K1ABC' in H(rep('K1ABC', 3), rep('K1ABC', 2, 1402060, first=3)), False)
check('split over two blocks', 'K1ABC' in H(rep('K1ABC', 3, t=T0+599), rep('K1ABC', 2, t=T0+600, first=3)), False)
check('same block, first and last second', 'K1ABC' in H(rep('K1ABC', 3, t=T0), rep('K1ABC', 2, t=T0+599, first=3)), True)
check('split over two bands', 'K1ABC' in H(rep('K1ABC', 3, 1399980), rep('K1ABC', 2, 1400010, first=3)), False)
# Held here
h = H(rep('K1ABC', 5))
for what, t, x, want in (('same place', T0+60, 1402000, True), ('0.5 kHz off', T0+60, 1402050, True), ('0.6 kHz off', T0+60, 1402060, False), ('0.5 kHz below', T0+60, 1401950, True), ('0.6 kHz below', T0+60, 1401940, False),
                         ('later in the hour', T0+3599, 1402000, True), ('next hour', T0+3600, 1402000, False), ('hour before, across midnight', T0-1, 1402000, False)):
    check(what, rule.held_here(h, 'K1ABC', t, x), want)
check('another band', rule.held_here(H(rep('K1ABC', 5, 1399980)), 'K1ABC', T0+60, 1400010), False)
# Verdicts: reported K1ABC, new call K1ABD (alike) or DL9XYZ (not alike)
A, B, U = 'K1ABC', 'K1ABD', 'DL9XYZ'
for what, args, want in (
    ('1 reported call held it here', (A, B, True, True, {A, B}, {A, B}), 'wrong'), ('1 comes before 2', (A, U, True, False, {A}, ()), 'wrong'),
    ('2 not alike, reported call held elsewhere', (A, U, False, True, {A, U}, {U}), 'wrong'), ('2 not alike, reported call in logs', (A, U, False, True, {U}, {A, U}), 'wrong'),
    ('2 not alike, reported call unknown', (A, U, False, True, {U}, {U}), 'not judged'),
    ('3 new call held it here', (A, B, False, True, {B}, ()), 'good'), ('3 even if the reported call is in logs', (A, B, False, True, {B}, {A}), 'good'),
    ('3 not if the reported call held elsewhere', (A, B, False, True, {A, B}, ()), 'not judged'),
    ('4 only the reported call is real, held', (A, B, False, False, {A}, ()), 'wrong'), ('4 only the reported call is real, logs', (A, B, False, False, (), {A}), 'wrong'),
    ('5 both real', (A, B, False, False, {A, B}, ()), 'not judged'), ('5 both real by logs', (A, B, False, False, (), {A, B}), 'not judged'),
    ('5 neither real', (A, B, False, False, (), ()), 'not judged'), ('3 comes before 4', (A, B, False, True, {B}, {A, B}), 'good'), ('5 only the new call is real but not here', (A, B, False, False, {B}, {B}), 'not judged')):
    check(what, rule.verdict(*args), want)
# Episodes: any of the hour's renames may be the one beside a held place
e = rule.episodes([(T0+60, 1, 1403000, A, B), (T0+120, 2, 1402000, A, B), (T0+3700, 3, 1402000, A, B)], H(rep(B, 5)), set())
check('episodes', e, {(A, B, T0//3600): 'good', (A, B, T0//3600+1): 'not judged'})
# Order of the input must not matter
rng = random.Random(1); rows = [(T0+rng.randrange(7200), 1400000+rng.randrange(600), f'SK{rng.randrange(40)}-{rng.randrange(3)}', rng.choices((A, B, U, 'K1AB', 'DL9XYA', 'JA7QQQ'), (12, 1, 12, 1, 1, 6))[0]) for _ in range(3000)]
want = {c: sorted(v) for c, v in H(rows).items()}; check('something is held in the scrambled test', len(want) > 2, True)
for _ in range(5): rng.shuffle(rows); check('scrambled input', {c: sorted(v) for c, v in H(rows).items()}, want)
print(n, 'checks passed')
