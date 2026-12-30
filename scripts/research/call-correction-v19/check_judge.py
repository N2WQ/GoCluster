"""Checks judge.py on made-up results placed exactly on each limit and just past it.
usage: python -I check_judge.py
"""
import copy, json, os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import judge
def metric(tier, outcome, base, trial, spots, lo=0.0): return {'tier': tier, 'outcome': outcome, 'band': 'all', 'base': base, 'trial': trial, 'spots': spots, 'rate_change': (trial-base)/spots, 'rate_change_lo': lo}
def paired(genuine, near, two, other, hidden, hi=.67, lo=-.005):
    return [{'genuine_rename_ratio': {'base': 1000, 'trial': genuine, 'ratio': genuine/1000, 'ratio_hi': hi}, 'metrics': [
        metric('genuine', 'renamed', 1000, genuine, 10**6), metric('L3', 'fixed', 5000, near, 10000, lo), metric('L3b', 'fixed', 500, two, 1000),
        metric('L4', 'renamed', 300, other, 9000), metric('genuine', 'suppressed', 0, hidden, 10**6)]}]
def seen(g, n): return {'visible': {k: {'genuine_renamed': g, 'near_busts': n} for k in 'abcd'}}
def tab(wrong, good, rest, rw, alike): return {'truly wrong': {'alike': {'wrong': 0, 'good': good, 'not judged': alike-good}, 'unrelated': {'wrong': wrong, 'good': 0, 'not judged': rest}},
    'truly right': {'alike': {'wrong': rw, 'good': 1000-rw, 'not judged': 0}, 'unrelated': {'wrong': 0, 'good': 0, 'not judged': 0}}, 'right, farther off': {k: {'wrong': 0, 'good': 0, 'not judged': 0} for k in ('alike', 'unrelated')}}
S0 = {'wrong_share': .05, 'good': 10000, 'wrong': 100, 'old_good': 5000, 'corrected_share': .1, 'corrected_wrong': 200.0}
def world():
    """Every measure sits exactly on its limit."""
    q = {'base': dict(S0), 'trial': {'wrong_share': .05, 'good': 10001, 'wrong': 110, 'old_good': 5001, 'corrected_share': .1, 'corrected_wrong': 220.0}, 'lost_good_share': .02, 'old_lost_good_share': .02, 'wrong_share_change_hi': .0025}
    return {'ga': paired(500, 5000, 490, 300, 100), 'gac1': paired(500, 5300, 490, 300, 100), 'vis': {'arms': {'s': seen(400, 50), 'ga': seen(300, 50), 'gac1': seen(300, 50)}},
            'C': {'contests': {'x': {a: tab(50, 20, 0, 20, 50) for a in ('s', 'ga', 'gac1')}}, 'ordinary': {'ga': q, 'gac1': copy.deepcopy(q)}}}
def run(w):
    with tempfile.TemporaryDirectory() as d:
        for a in ('ga', 'gac1'): os.makedirs(f'{d}/x_{a}'); json.dump(w[a], open(f'{d}/x_{a}/paired.json', 'w'))
        json.dump(w['vis'], open(f'{d}/visible_x.json', 'w')); logs = [judge.Log() for _ in range(3)]
        judge.rule_checks(w['C'], ['x'], ('s', 'ga'), logs[0]); judge.contest_limits(d, w['C'], ['x'], 'ga', logs[1]); judge.ordinary_limits(w['C']['ordinary']['ga'], logs[1])
        judge.contest_limits(d, w['C'], ['x'], 'gac1', logs[2]); judge.second_look(d, ['x'], logs[2])
    return [sorted({l.split()[1] for l in g.lines if l.startswith('FAIL')}) for g in logs]
n = 0
def check(what, got, want):
    global n; n += 1
    if got != want: sys.exit(f'WRONG ANSWER: {what}: {got}, want {want}')
check('all on the limit', run(world()), [[], [], []])
def m(a, tier, outcome, field, v):
    def go(w): next(x for x in w[a][0]['metrics'] if (x['tier'], x['outcome']) == (tier, outcome))[field] = v
    return go
def o(field, v, side=None):
    def go(w): q = w['C']['ordinary']['ga']; (q[side] if side else q)[field] = v
    return go
def t(a, k, y, v, x): 
    def go(w): w['C']['contests']['x'][a][k][y][v] = x
    return go
def ratio(f, v):
    def go(w): w['ga'][0]['genuine_rename_ratio'][f] = v
    return go
def vis(f, v, name='c'):
    def go(w): w['vis']['arms']['ga']['visible'][name][f] = v
    return go
for what, go, want in (
    ('V1 today', t('s', 'truly wrong', 'unrelated', 'not judged', 1), [['V1'], [], []]), ('V1 1+2', t('ga', 'truly wrong', 'unrelated', 'not judged', 1), [['V1'], [], []]),
    ('V2', t('ga', 'truly wrong', 'alike', 'good', 26), None), ('V3', t('s', 'truly right', 'alike', 'wrong', 21), [['V3'], [], []]),
    ('V3 with fixes farther off', t('ga', 'right, farther off', 'unrelated', 'wrong', 1), [['V3'], [], []]),
    ('F1', ratio('ratio', .501), [[], ['F1'], []]), ('F1 bound', ratio('ratio_hi', .671), [[], ['F1'], []]),
    ('F2', m('ga', 'L3', 'fixed', 'rate_change', -.0001), [[], ['F2'], []]), ('F2 bound', m('ga', 'L3', 'fixed', 'rate_change_lo', -.0051), [[], ['F2'], []]),
    ('F3', m('ga', 'L3b', 'fixed', 'rate_change', -.0101), [[], ['F3'], []]), ('F4', m('ga', 'L4', 'renamed', 'trial', 301), [[], ['F4'], []]),
    ('F5 renames in one setting', vis('genuine_renamed', 301), [[], ['F5'], []]), ('F5 busts in one setting', vis('near_busts', 51), [[], ['F5'], []]),
    ('F7', m('ga', 'genuine', 'suppressed', 'rate_change', .000101), [[], ['F7'], []]), ('F8', t('ga', 'truly wrong', 'alike', 'wrong', 1), [[], ['F8'], []]),
    ('O1', o('lost_good_share', .0201), [[], ['O1'], []]), ('O1 old', o('old_lost_good_share', .0201), [[], ['O1'], []]), ('O1 total', o('good', 10000, 'trial'), [[], ['O1'], []]), ('O1 old total', o('old_good', 5000, 'trial'), [[], ['O1'], []]),
    ('O2', o('wrong_share', .0501, 'trial'), [[], ['O2'], []]), ('O2 bound', o('wrong_share_change_hi', .0026), [[], ['O2'], []]), ('O2 corrected', o('corrected_share', .1001, 'trial'), [[], ['O2'], []]),
    ('O3', o('wrong', 111, 'trial'), [[], ['O3'], []]), ('O3 corrected', o('corrected_wrong', 220.1, 'trial'), [[], ['O3'], []]),
    ('S1', m('gac1', 'L3', 'fixed', 'trial', 5299), [[], [], ['S1']]), ('S2', m('gac1', 'genuine', 'renamed', 'trial', 521), [[], [], ['S2']]), ('S2 on the limit', m('gac1', 'genuine', 'renamed', 'trial', 520), [[], [], []])):
    w = world(); go(w)
    if want is None: w['C']['contests']['x']['ga']['truly wrong'] = {'alike': {'wrong': 0, 'good': 21, 'not judged': 29}, 'unrelated': {'wrong': 50, 'good': 0, 'not judged': 0}}; want = [['V2'], [], []]
    check(what, run(w), want)
w = world(); w['C']['ordinary']['ga']['trial'].update(corrected_share=None, corrected_wrong=None); check('no catch rate', run(w), [[], ['O2', 'O3'], []])
for args, want in (((False, True, True), 'No live change. The ordinary-day result is unproven.'), ((True, False, True), 'No live change.'), ((True, True, False), 'A separate plan to make changes 1+2 live.')): check(str(args), judge.outcome(*args), want)
check('second look too', judge.outcome(True, True, True).startswith('A separate plan to make changes 1+2 live. The second look stays off'), True)
print(n, 'checks passed')
