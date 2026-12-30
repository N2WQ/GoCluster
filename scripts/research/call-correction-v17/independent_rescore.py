"""Separate recount of one contest, by a reviewer who had read the scorer's
source and results. It checks the counting, not the label rules themselves.

It parses the Cabrillo logs, labels spots from the written contract in
cmd/callcorr_truth/README.md and joins the two replay outputs by ordinal. It
also counts a group the scorer leaves unlabeled: confirmed calls within two
letters of the runner, or of a caller the runner had just logged.

usage: python -I independent_rescore.py LOG_DIR ARMS_DIR DAY1,DAY2
ARMS_DIR holds {ship,trial}/rbn_replay/DAY/per_spot.jsonl. Prints JSON.
"""
import json,os,sys,collections,bisect,calendar,statistics
LOGS=sys.argv[1]
ARM=sys.argv[2]+'/%s/rbn_replay/%s/per_spot.jsonl'
DAYS=sys.argv[3].split(',')
BANDS=[('160m',1800,2000),('80m',3500,4000),('40m',7000,7300),('20m',14000,14350),('15m',21000,21450),('10m',28000,29700),('30m',10100,10150),('17m',18068,18168),('12m',24890,24990),('60m',5330,5410),('6m',50000,54000)]
def band(f):
    for b,lo,hi in BANDS:
        if lo<=f<=hi: return b
    return None
EDGE={1800,3500,7000,14000,21000,28000}
T=lambda f:int(round(f*10))
def lev(a,b):
    p=list(range(len(b)+1))
    for i,x in enumerate(a,1):
        c=[i]
        for j,y in enumerate(b,1): c.append(min(p[j]+1,c[-1]+1,p[j-1]+(x!=y)))
        p=c
    return p[-1]
def lmed(v): v=sorted(v); return v[(len(v)-1)//2]
loggers=set(); worked=collections.Counter(); qs=collections.defaultdict(list); segs=[]
logs=[]
for fn in sorted(os.listdir(LOGS)):
    call=None;Q=[]
    for l in open(os.path.join(LOGS,fn),encoding='latin-1'):
        u=l.strip().upper()
        if u.startswith('CALLSIGN:'): call=u[9:].strip()
        elif u.startswith('QSO:'):
            f=u.split()
            if len(f)<9 or f[2]!='CW': continue
            try: fr=float(f[1]); y,m,d=map(int,f[3].split('-')); t=calendar.timegm((y,m,d,int(f[4][:2]),int(f[4][2:]),0))
            except Exception: continue
            b=band(fr)
            if not b: continue
            tx=f[-1] if len(f)>=12 and f[-1] in('0','1') else '0'
            Q.append((t,T(fr),f[8],b,tx,fr))
    if not Q: continue
    if not call: continue
    loggers.add(call)
    for w in {q[2] for q in Q}: worked[w]+=1
    edge=sum(1 for q in Q if round(q[5]) in EDGE)
    var=any(max(x)-min(x)>0.01 for x in [[q[5] for q in Q if q[3]==b] for b in {q[3] for q in Q}])
    if len(Q)>=10 and (edge/len(Q)>=.5 or not var): continue
    i=len(logs); logs.append(call)
    parts=collections.defaultdict(list)
    for q in Q:
        if round(q[5]) in EDGE: continue
        qs[call,q[3]].append(q[:3]); parts[q[3],q[4]].append(q)
    for (b,tx),L in parts.items():
        L.sort(key=lambda q:q[0]); s=0
        while s<len(L):
            e=s
            while e+1<len(L) and L[e+1][0]-L[e][0]<=600 and abs(L[e+1][1]-L[s][1])<=10: e+=1
            if e-s+1>=5: segs.append(dict(call=call,band=b,t0=L[s][0],t1=L[e][0]+60,lf=lmed([q[1] for q in L[s:e+1]]),n=e-s+1,log=i,fs=None))
            s=e+1
for v in qs.values(): v.sort()
real=lambda c:c in loggers or worked[c]>=3
bycb=collections.defaultdict(list)
for s in segs: bycb[s['call'],s['band']].append(s)
rows=[]; self_=collections.defaultdict(list)
for d in DAYS:
    ren={}
    for l in open(ARM%('trial',d),'rb'):
        if b'"trial":"renamed"' in l:
            r=json.loads(l); ren[r['ord']]=(r['out'],r['term'])
    for l in open(ARM%('ship',d),'rb'):
        r=json.loads(l)
        if r.get('footer') or r.get('mode')!='CW' or r.get('beacon'): continue
        b=band(r['f']); x=T(r['f'])
        o=(r['out'],r['term']); n=ren.pop(r['ord'],None)
        rows.append((r['raw'],b,x,r['t'],o[0],o[1],n))
        if (r['raw'],b) in bycb: self_[r['raw'],b].append((r['t'],x))
    assert not ren
for v in self_.values(): v.sort()
for s in segs:
    z=[x for t,x in self_[s['call'],s['band']] if s['t0']<=t<s['t1'] and -10<=x-s['lf']<=15]
    if len(z)>=3: s['fs']=lmed(z)
    s['ns']=len(z)
# clock offsets
prev={}
for v in bycb.values():
    for a in v:
        p=[o['t1'] for o in v if o is not a and o['t1']<=a['t0']]
        if p: prev[id(a)]=max(p)
per=collections.defaultdict(list)
for s in segs:
    if s['fs'] is None: continue
    sp=self_[s['call'],s['band']]; frm=max(s['t0']-1800,prev.get(id(s),0))
    near=[t for t,x in sp if abs(x-s['fs'])<=2]
    i=bisect.bisect_left(near,frm)
    if i<len(near) and near[i]<=s['t0']+1800 and not (i>0 and near[i-1]>=near[i]-1800): per[s['log']].append(s['t0']+30-near[i])
med={i:lmed(v) for i,v in per.items() if len(v)>=3}; typ=lmed(list(med.values()))
bad={i for i,m in med.items() if abs(m-typ)>120}
idx=collections.defaultdict(list)
for s in segs:
    if s['fs'] is None or s['log'] in bad: continue
    for k in range(s['t0']//600,(s['t1']-1)//600+1):
        for x in range(s['fs']-2,s['fs']+3): idx[s['band'],k,x].append(s)
def wrk(call,b,lo,hi):
    v=qs.get((call,b),[]); i=bisect.bisect_left(v,(lo,))
    while i<len(v) and v[i][0]<=hi: yield v[i]; i+=1
catlog={}
for i,c in enumerate(logs): catlog.setdefault(c,i)
R=collections.defaultdict(collections.Counter); sh=lambda o,t,raw,truth:'suppressed' if t!='output' else 'unchanged' if o==raw else 'fixed' if o==truth else 'other'
extra=collections.Counter()
for raw,b,x,t,o,tm,n in rows:
    no,nt=n or (o,tm)
    lab=None
    for s in bycb.get((raw,b),()):
        if s['log'] not in bad and s['t0']<=t<s['t1'] and -10<=x-s['lf']<=15: lab='L1';truth=raw;break
    N=[s for s in idx.get((b,t//600,x),()) if s['t0']<=t<s['t1']]
    if not lab:
        for s in N:
            if s['call']!=raw and any(q[2]==raw for q in wrk(s['call'],b,t-239,t+180)): lab='L2';truth=raw;break
    if not lab and raw in catlog and catlog[raw] not in bad and any(abs(q[1]-x)<=10 for q in wrk(raw,b,t-60,t+120)): lab='L2own';truth=raw
    if not lab and len(N)==1 and N[0]['call']!=raw:
        s=N[0]; rn=s['call']; truth=rn; d=lev(raw,rn); cont=raw in rn or rn in raw
        if not real(raw):
            if d<=1 or cont:
                lab='L3'
            elif d==2: lab='L3b'
            else: lab='garbage'
        elif d<=2: lab='both confirmed, within 2'
        elif not any(lev(raw,q[2])<=2 for q in wrk(rn,b,t-180,t+180)): lab='L4'
        else: lab='confirmed, like a logged caller'
    if n: 
        extra[lab or ('no active runner' if not N else 'several runners')]+=1
        if lab and lab.startswith('both conf'): extra['  of which renamed to the runner']+= no==truth
    if not lab: continue
    a,c=sh(o,tm,raw,truth),sh(no,nt,raw,truth)
    R[lab][('ship',a)]+=1; R[lab][('trial',c)]+=1; R[lab]['n']+=1
    if n and a!=c: R[lab][('move',a,c)]+=1
    if lab=='L3':
        k='L3 lev1' if lev(raw,truth)<=1 else 'L3 containment lev>=2'; R[k][('ship',a)]+=1; R[k][('trial',c)]+=1; R[k]['n']+=1
TIERS={'L3':'L3','L3 one letter':'L3 lev1','L3 contained only':'L3 containment lev>=2','L3b':'L3b','L1':'L1','L2':'L2','L2own':'L2own','L4':'L4','unlabeled: within 2 of the runner':'both confirmed, within 2','unlabeled: within 2 of a logged caller':'confirmed, like a logged caller'}
out={'days':DAYS,'cw_spots':len(rows),'extra_renames':dict(extra),'tiers':{}}
for name,k in TIERS.items():
    c=R[k]; g=lambda arm:{o:c[arm,o] for o in('fixed','other','unchanged','suppressed')}
    out['tiers'][name]={'spots':c['n'],'shipped':g('ship'),'trial':g('trial')}
json.dump(out,sys.stdout,indent=1); print()
