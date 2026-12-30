"""count.py with one change: portable endings and SSIDs in the contest logs are dropped, as the Go scorer does."""
import collections, os, re, sys
D=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,D)
import count
def norm(x):
    def base(x):
        x=x.strip().replace('.','/').removesuffix('/')
        for s in ('/QRP','/MM','/AM','/M','/P'):
            if x.endswith(s): return x.removesuffix(s)
        return x
    y=base(x); z=re.sub(r'-\d+$','',y); return y if z==y else base(z)
def logged(folder):
    sent, worked = set(), collections.Counter()
    for fn in sorted(os.listdir(folder)):
        owner, met = '', set()
        for l in open(os.path.join(folder, fn), encoding='latin-1'):
            l = l.upper()
            if l.startswith('CALLSIGN:'): p = l[9:].split(); owner = norm(p[0]) if p else ''
            elif l.startswith('QSO:'):
                p = l[4:].split()
                if len(p) >= 8 and p[1] == 'CW': met.add(norm(p[7]))
        if owner and met: sent.add(owner); worked.update(met)
    return sent | {c for c, n in worked.items() if n >= count.rule._L['logs_min']}
count.logged=logged
if __name__=='__main__': count.main()
