"""Applies the preset limits in limits.json. It makes no choices of its own.

usage: python -I judge.py SCORES COUNTS.json CONTEST[,CONTEST] QUIET_NAME
SCORES holds <contest>_<arm>/paired.json and visible_<contest>.json from the
v18 scoring scripts, and <QUIET_NAME>_<arm>/paired.json, which must agree with
COUNTS.json, the output of count.py, on the old way of counting.
Arms: s today's method, ga changes 1+2, gac1 changes 1+2+3 cautious.
"""
import json, os, sys
L = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'limits.json')))
load = lambda p: json.load(open(p, encoding='utf-8'))
class Log:
    def __init__(self): self.lines, self.ok = [], True
    def check(self, cond, text): self.lines.append(('PASS ' if cond else 'FAIL ')+text); self.ok &= bool(cond)
def near(a, b): return a <= b+1e-12
def rule_checks(C, contests, arms, log):
    for c in contests:
        for a in arms:
            t = C['contests'][c][a]; both = lambda *k: {v: sum(t[x][y][v] for x in k for y in ('alike', 'unrelated')) for v in ('wrong', 'good', 'not judged')}
            w = both('truly wrong'); n = sum(w.values())
            log.check(n and w['wrong']/n >= L['V1']['truly_wrong_caught_min'], f"V1 {c} {a}: {w['wrong']} of {n} truly wrong renames caught, {w['wrong']/max(n, 1):.1%}")
            log.check(n and w['good']/n <= L['V2']['truly_wrong_called_good_max'], f"V2 {c} {a}: {w['good']} of {n} called good, {w['good']/max(n, 1):.1%}")
            for what, k in (('one or two letters off', ('truly right',)), ('any distance', ('truly right', 'right, farther off'))):
                r = both(*k); m = sum(r.values())
                log.check(m and r['wrong']/m <= L['V3']['truly_right_called_wrong_max'], f"V3 {c} {a}: {r['wrong']} of {m} truly right fixes ({what}) called wrong, {r['wrong']/max(m, 1):.2%}")
def contest_limits(S, C, contests, a, log):
    for c in contests:
        r = load(f'{S}/{c}_{a}/paired.json')[0]; m = {(x['tier'], x['outcome']): x for x in r['metrics'] if x['band'] == 'all'}
        q = r['genuine_rename_ratio']
        log.check(near(q['ratio'], L['F1']['genuine_ratio_max']) and near(q['ratio_hi'], L['F1']['genuine_ratio_hi_max']), f"F1 {c}: genuine renamed {q['base']} to {q['trial']}, {q['ratio']:.1%} of today (upper bound {q['ratio_hi']:.1%})")
        n = m['L3', 'fixed']; log.check(n['rate_change'] >= L['F2']['near_fix_change_min'] and n['rate_change_lo'] >= L['F2']['near_fix_change_lo_min'], f"F2 {c}: near busts fixed {n['base']/n['spots']:.1%} to {n['trial']/n['spots']:.1%}, change {n['rate_change']:+.2%} (lower bound {n['rate_change_lo']:+.2%})")
        n = m['L3b', 'fixed']; log.check(n['rate_change'] >= L['F3']['two_letter_fix_change_min'], f"F3 {c}: two-letter busts fixed {n['base']/n['spots']:.1%} to {n['trial']/n['spots']:.1%}, change {n['rate_change']:+.2%}")
        n = m['L4', 'renamed']; log.check(n['trial']-n['base'] <= L['F4']['other_confirmed_renamed_increase_max'], f"F4 {c}: other confirmed stations renamed {n['base']} to {n['trial']}")
        v = load(f'{S}/visible_{c}.json')['arms']; assert len(v['s']['visible']) == len(v[a]['visible']) == 4
        for name, b in v['s']['visible'].items():
            t = v[a]['visible'][name]
            log.check(t['genuine_renamed'] <= L['F5']['visible_genuine_ratio_max']*b['genuine_renamed'] and t['near_busts']-b['near_busts'] <= L['F5']['visible_near_bust_increase_max'], f"F5 {c} {name}: visible genuine renames {b['genuine_renamed']} to {t['genuine_renamed']} ({t['genuine_renamed']/b['genuine_renamed']:.1%}), visible near busts {b['near_busts']} to {t['near_busts']}")
        n = m['genuine', 'suppressed']; log.check(n['rate_change'] <= L['F7']['genuine_hidden_increase_max'], f"F7 {c}: genuine stations hidden {n['base']} to {n['trial']} of {n['spots']}, change {n['rate_change']:+.4%}")
        x, y = (sum(C['contests'][c][z]['truly wrong']['alike'].values()) for z in ('s', a))
        log.check(y-x <= L['F8']['look_alike_genuine_episodes_increase_max'], f"F8 {c}: genuine stations renamed to a look-alike, episodes {x} to {y}")
def ordinary_limits(q, log):
    s, t = q['base'], q['trial']; top = L['O1']['lost_good_max']
    for what, b, n, lost in (('new counting', s['good'], t['good'], q['lost_good_share']), ('old counting', s['old_good'], t['old_good'], q['old_lost_good_share'])):
        log.check(near(lost, top) and n > b, f"O1 {what}: good fixes {b} to {n}, {lost:.2%} of today's lost")
    log.check(t['wrong_share']-s['wrong_share'] <= L['O2']['wrong_share_increase_max'], f"O2 counted: wrong share {s['wrong_share']:.2%} to {t['wrong_share']:.2%}")
    log.check(q['wrong_share_change_hi'] <= L['O2']['wrong_share_increase_hi_max'], f"O2 upper bound of the counted change: {q['wrong_share_change_hi']*100:+.2f} points")
    can = None not in (s['corrected_share'], t['corrected_share']); f = lambda v, z: 'cannot be worked out' if v is None else format(v, z)
    log.check(can and t['corrected_share'] <= s['corrected_share']+L['O2']['wrong_share_increase_max'], f"O2 corrected: wrong share {f(s['corrected_share'], '.2%')} to {f(t['corrected_share'], '.2%')}")
    log.check(near(t['wrong'], L['O3']['wrong_number_ratio_max']*s['wrong']), f"O3 counted: wrong renames {s['wrong']} to {t['wrong']}")
    log.check(can and near(t['corrected_wrong'], L['O3']['wrong_number_ratio_max']*s['corrected_wrong']), f"O3 corrected: wrong renames {f(s['corrected_wrong'], '.0f')} to {f(t['corrected_wrong'], '.0f')}")
def second_look(S, contests, log):
    for c in contests:
        m = [{(x['tier'], x['outcome']): x for x in load(f'{S}/{c}_{a}/paired.json')[0]['metrics'] if x['band'] == 'all'} for a in ('ga', 'gac1')]
        n = lambda i, *k: m[i][k]['trial']; gain = (n(1, 'L3', 'fixed')-n(0, 'L3', 'fixed'))/m[0]['L3', 'fixed']['spots']
        right = n(1, 'L3', 'fixed')-n(0, 'L3', 'fixed')+n(1, 'L3b', 'fixed')-n(0, 'L3b', 'fixed'); extra = n(1, 'genuine', 'renamed')-n(0, 'genuine', 'renamed')
        log.check(gain >= L['S1']['near_fix_gain_min'], f"S1 {c}: near busts fixed {gain*100:+.2f} points on top of 1+2")
        log.check(extra <= 0 or right/extra >= L['S2']['right_fixes_per_extra_genuine_rename_min'], f"S2 {c}: {right} more right fixes, {extra:+d} genuine renames"+(f", {right/extra:.1f} per extra rename" if extra > 0 else ''))
def outcome(rule_ok, main_ok, second_ok):
    if not rule_ok: return 'No live change. The ordinary-day result is unproven.'
    if not main_ok: return 'No live change.'
    return 'A separate plan to make changes 1+2 live.'+(' The second look stays off; propose how to test it on ordinary days.' if second_ok else '')
def main():
    S, C, contests = sys.argv[1], load(sys.argv[2]), sys.argv[3].split(',')
    assert sorted(C['contests']) == sorted(contests)
    for c in contests: assert load(f'{S}/visible_{c}.json')['days'] == C['contest_days'][c], (c, 'the counts cover different days')
    for a in ('ga', 'gac1'):
        e, q = load(f'{S}/{sys.argv[4]}_{a}/paired.json')[0]['episodes'], C['ordinary'][a]
        assert (e['base']['good'], e['base']['wrong'], e['trial']['good'], e['trial']['wrong'], e['lost_good']) == (q['base']['old_good'], q['base']['old_wrong'], q['trial']['old_good'], q['trial']['old_wrong'], q['old_lost_good']), (a, 'old counting differs from the scorer')
    print('old counting agrees with the scorer')
    rule, main_, extra, info = Log(), Log(), Log(), Log()
    rule_checks(C, contests, ('s', 'ga'), rule); contest_limits(S, C, contests, 'ga', main_); ordinary_limits(C['ordinary']['ga'], main_)
    contest_limits(S, C, contests, 'gac1', extra); second_look(S, contests, extra); ordinary_limits(C['ordinary']['gac1'], info); rule_checks(C, contests, ('gac1',), info)
    for title, log in (('RULE CHECKS', rule), ('CHANGES 1+2', main_), ('SECOND LOOK, contest only', extra)): print(title+'\n'+'\n'.join(log.lines)+'\n=> '+('all met' if log.ok else 'at least one missed'))
    print('FOR INFORMATION: second look on ordinary days, and the rule on its renames\n'+'\n'.join(x[5:] for x in info.lines))
    print('RESULT', outcome(rule.ok, main_.ok, extra.ok))
if __name__ == '__main__': main()
