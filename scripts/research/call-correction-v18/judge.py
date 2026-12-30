"""Applies the preset rules in limits.json. It makes no choices of its own.

usage: python -I judge.py steps SCORES CONTEST1,CONTEST2 : picks what to keep
       python -I judge.py final SCORES ARM CONTEST[,CONTEST2] : checks F1 to F7
SCORES holds <contest>_<arm>/paired.json, quiet_<arm>/paired.json and
visible_<contest>.json, every arm scored against the shipped arm "s".
Arms: g, ga, gc1, gc2, gac1, gac2.
"""
import json, os, sys
L = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'limits.json')))
S = sys.argv[2]
def paired(name): return json.load(open(f'{S}/{name}/paired.json'))[0]
def contest(name, arm):
    r = paired(f'{name}_{arm}')
    m = {(x['tier'], x['outcome']): x for x in r['metrics'] if x['band'] == 'all'}
    side = 'trial'
    return {'genuine': m['genuine', 'renamed'][side], 'near': m['L3', 'fixed'][side], 'near_n': m['L3', 'fixed']['spots'],
            'two': m['L3b', 'fixed'][side], 'two_n': m['L3b', 'fixed']['spots'], 'm': m, 'r': r,
            'base': {'genuine': m['genuine', 'renamed']['base'], 'near': m['L3', 'fixed']['base'], 'two': m['L3b', 'fixed']['base']}}
def lost(arm): return paired(f'quiet_{arm}')['episodes']['lost_good_share']
def ok(cond, text, log): log.append(('PASS ' if cond else 'FAIL ')+text); return cond
def step(prev, cur, rule, contests, log):
    """Second look (or its distance 2) against the arm it builds on."""
    good = ok(lost(cur) <= L['lost_good_max'], f"{cur}: shipped good fixes lost {lost(cur):.2%}", log)
    for c in contests:
        a, b = contest(c, prev), contest(c, cur)
        gain, extra = (b['near']-a['near'])/b['near_n'], b['genuine']-a['genuine']; right = b['near']-a['near']+b['two']-a['two']
        good &= ok(gain >= rule['near_fix_gain_min'], f"{c}: {cur} adds {gain:+.2%} near-bust fixes to {prev}", log)
        good &= ok(extra <= 0 or right/extra >= rule['right_fixes_per_extra_genuine_rename_min'], f"{c}: {right} more right fixes, {extra:+d} genuine renames"+(f", {right/extra:.1f} per extra rename" if extra > 0 else ''), log)
    return good
def steps(contests):
    log = []; g, a = L['step_g'], L['step_a']
    good = ok(lost('g') <= L['lost_good_max'], f"g: shipped good fixes lost {lost('g'):.2%}", log)
    for c in contests:
        x = contest(c, 'g'); cut = 1-x['genuine']/x['base']['genuine']; cost = (x['base']['near']-x['near'])/x['near_n']
        good &= ok(cut >= g['genuine_cut_min'], f"{c}: g cuts genuine renames by {cut:.1%}", log)
        good &= ok(cost <= g['near_fix_cost_max'], f"{c}: g costs {cost:.2%} of near-bust fixes", log)
    if not good: return None, log+['=> the guard failed, the trial stops']
    keep_a = ok(lost('ga') <= L['lost_good_max'], f"ga: shipped good fixes lost {lost('ga'):.2%}", log)
    for c in contests:
        x, y = contest(c, 'g'), contest(c, 'ga'); gain = (y['near']-x['near'])/y['near_n']; cut = 1-y['genuine']/x['genuine']
        better = gain >= a['near_fix_gain_min'] and cut >= 0 or cut >= a['genuine_cut_min'] and gain >= -a['near_fix_loss_allowed']
        keep_a &= ok(better, f"{c}: ga changes near-bust fixes by {gain:+.2%} and genuine renames by {-cut:+.1%} against g", log)
    base = 'ga' if keep_a else 'g'; log.append(f"=> {'keep' if keep_a else 'drop'} A; base is {base}")
    final = base
    if step(base, base+'c1', L['step_c'], contests, log):
        final = base+'c1'
        if step(base+'c1', base+'c2', L['step_c_distance2'], contests, log): final = base+'c2'
    elif step(base, base+'c2', L['step_c'], contests, log): final = base+'c2'
    return final, log+[f'=> final combination: {final}']
def final(arm, contests):
    log, passed = [], True
    for c in contests:
        x = contest(c, arm); m = x['m']; q = x['r']['genuine_rename_ratio']
        passed &= ok(q['ratio'] <= L['F1']['genuine_ratio_max'] and q['ratio_hi'] <= L['F1']['genuine_ratio_hi_max'], f"F1 {c}: genuine renamed {q['base']} to {q['trial']}, {q['ratio']:.1%} of shipped (upper bound {q['ratio_hi']:.1%})", log)
        n = m['L3', 'fixed']; passed &= ok(n['rate_change'] >= L['F2']['near_fix_change_min'] and n['rate_change_lo'] >= L['F2']['near_fix_change_lo_min'], f"F2 {c}: near busts fixed {n['base']/n['spots']:.1%} to {n['trial']/n['spots']:.1%}, change {n['rate_change']:+.2%} (lower bound {n['rate_change_lo']:+.2%})", log)
        n = m['L3b', 'fixed']; passed &= ok(n['rate_change'] >= L['F3']['two_letter_fix_change_min'], f"F3 {c}: two-letter busts fixed {n['base']/n['spots']:.1%} to {n['trial']/n['spots']:.1%}, change {n['rate_change']:+.2%}", log)
        n = m['L4', 'renamed']; passed &= ok(n['trial']-n['base'] <= L['F4']['other_confirmed_renamed_increase_max'], f"F4 {c}: other confirmed stations renamed {n['base']} to {n['trial']}", log)
        v = json.load(open(f'{S}/visible_{c}.json'))['arms']; assert len(v['s']['visible']) == 4
        for name, b in v['s']['visible'].items():
            t = v[arm]['visible'][name]
            passed &= ok(t['genuine_renamed'] <= L['F5']['visible_genuine_ratio_max']*b['genuine_renamed'] and t['near_busts']-b['near_busts'] <= L['F5']['visible_near_bust_increase_max'], f"F5 {c} {name}: visible genuine renames {b['genuine_renamed']} to {t['genuine_renamed']} ({t['genuine_renamed']/b['genuine_renamed']:.1%}), visible near busts {b['near_busts']} to {t['near_busts']}", log)
        n = m['genuine', 'suppressed']; passed &= ok(n['rate_change'] <= L['F7']['genuine_hidden_increase_max'], f"F7 {c}: genuine stations hidden {n['base']} to {n['trial']} of {n['spots']}, change {n['rate_change']:+.4%}", log)
    e = paired(f'quiet_{arm}')['episodes']; b, t = e['base'], e['trial']
    passed &= ok(e['lost_good_share'] <= L['F6']['lost_good_max'] and t['good'] > b['good'], f"F6 good fixes {b['good']} to {t['good']}, shipped ones lost {e['lost_good']} ({e['lost_good_share']:.2%})", log)
    passed &= ok(t['wrong_share']-b['wrong_share'] <= L['F6']['wrong_share_increase_max'], f"F6 proven wrong share {b['wrong_share']:.2%} to {t['wrong_share']:.2%}", log)
    passed &= ok(t['wrong'] <= L['F6']['wrong_number_ratio_max']*b['wrong'], f"F6 proven wrong {b['wrong']} to {t['wrong']}", log)
    return passed, log+['=> '+('all limits met' if passed else 'at least one limit missed')]
if __name__ == '__main__':
    what, log = steps(sys.argv[3].split(',')) if sys.argv[1] == 'steps' else final(sys.argv[3], sys.argv[4].split(','))
    print('\n'.join(log)); print('RESULT', what)
