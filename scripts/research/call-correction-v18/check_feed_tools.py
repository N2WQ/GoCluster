"""Known-answer check of feed_sim and visible_counts on a hand-worked arm.

usage: python check_feed_tools.py FEED_SIM.exe RUN_DIR
RUN_DIR holds the shipped data/ folder. Every expected value below was worked
out by hand from the live rules, before the tools were run.
"""
import calendar, hashlib, json, os, pathlib, subprocess, sys, tempfile
sim, run = os.path.abspath(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve()
here = pathlib.Path(__file__).resolve().parent
T = calendar.timegm((2026, 12, 15, 12, 0, 0))
LOW1, LOW2 = sys.argv[3:5] if len(sys.argv) > 4 else ('DF2JP', 'WF8Z')  # Below the shipped score cutoff.
# ordinal, seconds, skimmer, reported, kHz, shown, state, stabilizer, outcome
DAY1 = [
    (0, 0, 'DL1AA', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'output'),       # delivered
    (1, 1, 'G4AAA', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'output'),       # another country: delivered
    (2, 2, 'DL2BB', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'output'),       # same country and zone: duplicate
    (3, 10, 'JA1AAA', 'A1AW', 14025, 'A1AW', 'confident', 'pass', 'output'),     # lookalike: hidden, unless its own report does not count yet
    (4, 20, 'K1AAA', 'A1AW', 14025, 'A1AW', 'confident', 'pass', 'output'),      # lookalike with an older report: hidden either way
    (5, 30, 'JA1AAA', 'W1AW', 14025, 'W1AX', 'confident', 'pass', 'output'),     # genuine station renamed: delivered
    (6, 40, 'K1AAA', 'W1AWE', 14025, 'W1AWE', 'split', 'pass', 'output'),        # bust in a split slot: never hidden
    (7, 50, 'JA1AAA', 'W1AWE', 14025, 'W1AW', 'confident', 'pass', 'output'),    # bust fixed: delivered
    (8, 60, 'DL1AA', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'rejected'),    # stopped before delivery
    (10, 102, 'DL2BB', 'OK1XX', 7010, 'OK1XX', 'confident', 'pass', 'output'),   # written first, arrived second: delivered
    (9, 100, 'DL1AA', 'OK1XX', 7010, 'OK1XX', 'confident', 'delay:unknown_or_nonrecent', 'output'),  # held 5 s: now a duplicate
    (13, 200, LOW1, 'K5ABD', 3520, 'K5ABD', 'confident', 'pass', 'output'),      # delivered; its skimmer gives no evidence
    (14, 201, LOW2, 'K5ABD', 3520, 'K5ABD', 'confident', 'pass', 'output'),      # the same
    (15, 210, 'DL1AA', 'K5ABC', 3520, 'K5ABC', 'confident', 'pass', 'output'),   # delivered only because of the cutoff
    (16, 300, 'DL1AA', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'output'),    # duplicate inside the window
]
DAY2 = [(0, 86400, 'DL1AA', 'W1AW', 14025, 'W1AW', 'confident', 'pass', 'output')]  # a new day: delivered
plain = [(0, 0), (0, 1), (0, 3), (0, 4), (0, 5), (0, 6), (0, 7), (0, 10), (0, 13), (0, 14), (0, 15), (1, 0)]
EXPECT = {'nohiding_0': plain, 'nohiding_1': plain, 'hiding_1': [x for x in plain if x != (0, 4)], 'hiding_0': [x for x in plain if x not in ((0, 3), (0, 4))]}
VISIBLE = {'hiding_0': 1, 'hiding_1': 2, 'nohiding_0': 3, 'nohiding_1': 3}  # Near busts shown; one genuine rename everywhere.
ok = True
def want(name, got, exp):
    global ok; good = got == exp; ok &= good; print('ok  ' if good else 'BAD ', name, '' if good else f'got {got} want {exp}')
with tempfile.TemporaryDirectory() as tmp:
    tmp = pathlib.Path(tmp); cfg = run/'data/config'; tables = ['data/rbn/priors/spotter_reliability.txt', 'data/rbn/priors/spotter_reliability_cw.txt']
    low = {l.split()[0]: float(l.split()[1]) for l in open(run/tables[1]) if l[0] != '#' and l.strip()}
    assert low[LOW1] < .949 and low[LOW2] < .949
    for day, rows in (('2026-12-15', DAY1), ('2026-12-16', DAY2)):
        d = tmp/'arm/rbn_replay'/day; d.mkdir(parents=True)
        json.dump({'input_hashes': {'config_dir': cfg.as_posix(), 'assets_sha256': {t: hashlib.sha256((run/t).read_bytes()).hexdigest() for t in tables}}}, open(d/'manifest.json', 'w'))
        with open(d/'per_spot.jsonl', 'w', newline='\n') as f:
            for o, t, de, raw, khz, shown, state, stab, term in rows:
                f.write(json.dumps(dict(date=day, ord=o, t=T+t, de=de, raw=raw, f=khz, snr=20, has_snr=True, mode='CW', out=shown, state=state, stab=stab, term=term), separators=(',', ':'))+'\n')
                if o == 10:  # Neither row belongs in a CW feed.
                    f.write(f'{{"date":"{day}","ord":11,"t":{T+103},"de":"DL1AA","raw":"IK1BCN","f":14100,"mode":"CW","beacon":true,"out":"IK1BCN","term":"output"}}\n')
                    f.write(f'{{"date":"{day}","ord":12,"t":{T+104},"de":"DL1AA","raw":"IK1RTY","f":14080,"mode":"RTTY","out":"IK1RTY","term":"output"}}\n')
            f.write(f'{{"footer":true,"date":"{day}","records":{len(rows)}}}\n')
    logs = tmp/'logs'; logs.mkdir()
    (logs/'w1aw.log').write_text('CALLSIGN: W1AW\n'+''.join(f'QSO: 14025 CW 2026-12-15 12{m:02d} W1AW 599 5 N{m}XYZ 599 4\n' for m in range(8)))
    def simulate(out, *extra, expect_ok=True):
        r = subprocess.run([sim, '-arm', str(tmp/'arm'), '-days', '2026-12-15,2026-12-16', '-cfg', 'data/config', '-cty', 'data/cty/cty.plist', '-out', str(tmp/out), *extra], cwd=run, capture_output=True, text=True)
        assert (r.returncode == 0) == expect_ok, r.stderr; return r
    def lines(out, setting): return [tuple(map(int, l.split()[:2])) for l in open(tmp/f'{out}_{setting}.txt') if not l.startswith('end')]
    simulate('feed'); simulate('open', '-cutoff=false')
    for s, exp in EXPECT.items(): want(f'delivered, {s}', sorted(lines('feed', s)), exp)
    want('without the cutoff the low skimmers outvote K5ABC', sorted(lines('open', 'hiding_0')), [x for x in EXPECT['hiding_0'] if x != (0, 15)])
    def count(prefix): return subprocess.run([sys.executable, '-I', str(here/'visible_counts.py'), str(logs), '2026-12-15,2026-12-16', f's={tmp/"arm"}={tmp/prefix}'], capture_output=True, text=True)
    r = count('feed'); assert r.returncode == 0, r.stderr
    got = json.loads(r.stdout)['arms']['s']
    want('decisions', {k: got['decisions'][k] for k in ('genuine_renamed', 'genuine_hidden', 'near_busts', 'near_busts_fixed')}, dict(genuine_renamed=1, genuine_hidden=1, near_busts=4, near_busts_fixed=1))
    for s, n in VISIBLE.items(): want(f'visible, {s}', (got['visible'][s].get('genuine_renamed'), got['visible'][s].get('near_busts')), (1, n))
    text = (tmp/'feed_hiding_0.txt').read_text().splitlines(keepends=True)
    def broken(name, new):
        for s in EXPECT: (tmp/f'bad_{s}.txt').write_text(''.join(new) if s == 'hiding_0' else (tmp/f'feed_{s}.txt').read_text())
        r = count('bad'); want('refused: '+name, (r.returncode != 0, 'AssertionError' in r.stderr), (True, True))
    broken('cut off', text[:5]); broken('one spot lost', text[1:]); broken('one spot twice', text[:-1]+text[:1]+['end 11\n'])
    broken('second day missing', [l for l in text if l[0] == '0']+['end 9\n']); broken("another arm's call", [l.replace('W1AX', 'W1AW') for l in text])
    m = tmp/'arm/rbn_replay/2026-12-16/manifest.json'; keep = m.read_text()
    for name, a, b in (('another configuration', 'data/config', 'data/other'), ('other scores', hashlib.sha256((run/tables[1]).read_bytes()).hexdigest(), '0'*64)):
        assert a in keep; m.write_text(keep.replace(a, b)); simulate('x', expect_ok=False); m.write_text(keep); want('refused: '+name, True, True)
    # A day cut short stops the simulator, and what it leaves behind is refused.
    p = tmp/'arm/rbn_replay/2026-12-16/per_spot.jsonl'; keep = p.read_text(); p.write_text(keep.split('\n')[0]+'\n'); simulate('cut', expect_ok=False); p.write_text(keep)
    r = count('cut'); want('refused: files left by a stopped simulator', (r.returncode != 0, 'AssertionError' in r.stderr), (True, True))
    # Arms hold different spots and so write the same input in another order.
    import shutil; shutil.copytree(tmp/'arm', tmp/'arm2'); q = tmp/'arm2/rbn_replay/2026-12-15/per_spot.jsonl'; L = q.read_text().splitlines(keepends=True)
    q.write_text(''.join([L[1], L[0]]+L[2:]))
    r = subprocess.run([sys.executable, '-I', str(here/'visible_counts.py'), str(logs), '2026-12-15,2026-12-16', f's={tmp/"arm"}={tmp/"feed"}', f't={tmp/"arm2"}={tmp/"feed"}'], capture_output=True, text=True)
    want('same input in another order is accepted', r.returncode, 0)
    q.write_text(q.read_text().replace('"t":%d' % (T+20), '"t":%d' % (T+21)))
    r = subprocess.run([sys.executable, '-I', str(here/'visible_counts.py'), str(logs), '2026-12-15,2026-12-16', f's={tmp/"arm"}={tmp/"feed"}', f't={tmp/"arm2"}={tmp/"feed"}'], capture_output=True, text=True)
    want('refused: different input', 'different input' in r.stderr, True)
print('all feed tool checks passed' if ok else 'FEED TOOL CHECK FAILED'); sys.exit(not ok)
