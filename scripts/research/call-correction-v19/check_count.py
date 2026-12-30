"""Checks count.py on small made-up inputs with answers worked out by hand. usage: python -I check_count.py"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import count, rule
n = 0
def check(what, got, want):
    global n; n += 1
    if got != want: sys.exit(f'WRONG ANSWER: {what}: got {got}, want {want}')
for args, want in ((('L1', 'A', 'B'), 'truly wrong'), (('L2own', 'A', 'B'), 'truly wrong'), (('L4', 'B', 'B'), 'other station'), (('L3', 'B', 'B'), 'truly right'), (('L3b', 'B', 'B'), 'truly right'),
                   (('L3', 'C', 'B'), 'wrong target'), (('garbage', 'B', 'B'), 'right, farther off'), (('garbage', 'C', 'B'), 'garbage'), ((None, None, 'B'), None)): check(args, count.kind(*args), want)
T = 1_700_006_400
class Logs:
    """K1ABC is a miscopy before 00:10, genuine after; the first minute has no label."""
    def place(self, own): self.own = dict(own)
    def label(self, r, b, x, t): return (None, None) if t < T+60 else ('L3', 'K1ABD') if t < T+600 else ('L1', r)
def ren(t, new='K1ABD'): return (t, 1, 1402000, 'K1ABC', new, '20m', 140200)
place = [(T//600, 14, 'K1ABD', 1402000, 1402000, 5, 0)]
got = {('s', 'd'): ([ren(T), ren(T+120), ren(T+900)], place, [('K1ABD', '20m', T, 140200)]), ('ga', 'd'): ([ren(T+900), ren(T+3600, 'DL9XYZ')], place, [])}
C = count.contest(got, ['d'], ['s', 'ga'], Logs(), {'K1ABC'})
check('earliest labeled report decides', C['s']['truly right']['alike'], {'wrong': 0, 'good': 1, 'not judged': 0})
check('only one kind per episode', sum(sum(z.values()) for k in C['s'].values() for z in k.values()), 1)
check('changed version', (C['ga']['truly wrong']['alike']['good'], C['ga']['truly wrong']['unrelated']['wrong']), (1, 1))
z = {'alike': {'wrong': 1, 'good': 1, 'not judged': 2}, 'unrelated': {'wrong': 9, 'good': 0, 'not judged': 1}}; y = {'alike': {'wrong': 2, 'good': 0, 'not judged': 0}, 'unrelated': {'wrong': 1, 'good': 0, 'not judged': 9}}
check('catch rates together', count.catch([{'truly wrong': z}, {'truly wrong': y}]), {'alike': .5, 'unrelated': .5})
check('corrected count', count.fix(3, 4, {'alike': .25, 'unrelated': .5}), 20.0)
check('kind never caught', (count.fix(3, 4, {'alike': 0, 'unrelated': .5}), count.fix(0, 4, {'alike': 0, 'unrelated': .5})), (None, 8.0))
check('share', count.share(1, 3), .25)
real = {'K1ABD'}; q = {('s', 'd'): ([ren(T), ren(T+3600)], place, []), ('ga', 'd'): ([ren(T), ren(T+7200)], place, [])}
conts = {'x': {a: {'truly wrong': z} for a in ('s', 'ga')}}
r = count.quiet(q, ['d'], ['s', 'ga'], real, conts, set())['ga']
check('good, not judged and lost', (r['base']['good'], r['base']['not_judged'], r['lost_good'], r['base']['old_good'], r['old_lost_good']), (1, 1, 0, 2, 1))
print(n, 'checks passed')
