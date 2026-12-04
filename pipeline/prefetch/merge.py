#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""base-prefetch/merge.py DAY [--no-tail]
After ET close: (1) resolve S,E,A,B with the nightly's own blocks.day_range (same resolver as tr.py); (2) prove the intraday
rounds tile [A, C] with no gap/overlap; (3) re-read boundary headers: stored hash == canonical hash at every round's first/last
block and parentHash(first of round i+1) == hash(last of round i); any mismatch -> that round's segments are refetched whole
(never patched) and re-checked; (4) fetch only the tail [C+1, B] for every stream; (5) per stream prove coverage == [start, B]
exactly (start = A, or OS for the v4 Initialize overlay scan), dedupe by (txHash, logIndex); (6) write per-family raw-set
count + sha256 of the sorted (txHash, logIndex) keys and mark the store merged/verified for hook/sitecustomize.py."""
import json,os,sys,time,datetime,collections,shutil
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import *
day=sys.argv[1]; NOTAIL='--no-tail' in sys.argv or '--dry' in sys.argv; DRY='--dry' in sys.argv; rpc=Rpc(); T0=time.time(); M=load_manifest(day); D=sdir(day)
now=lambda: datetime.datetime.now().astimezone().isoformat(timespec='seconds')
FAIL=[]
sys.path.insert(0,R); import blocks
if DRY:   # live dry run on the current (unfinished) day: no resolver, B := last intraday round end; never used for a row
  S,E,A=M['S'],M['E'],M['A_provisional']; B=max(r['to'] for r in M['rounds'] if r['kind']=='intraday' and r['state']=='done')
else: S,E,A,B=blocks.day_range(day)
print('RANGE',S,E,A,B,flush=True)
if A!=M['A_provisional']: sys.exit(f'FAIL: resolved A {A} != provisional A {M["A_provisional"]}: every chunk is invalid, refetch the day')
assert S==M['S'] and E==M['E']
R_=sorted([r for r in M['rounds'] if r['kind']=='intraday' and r['state']=='done'],key=lambda r:r['from'])
tiling=[]; prev=A-1
for r in R_:
  if r['from']!=prev+1: FAIL.append(f"round tiling: {r['name']} starts {r['from']} expected {prev+1}")
  tiling.append([r['name'],r['from'],r['to']]); prev=r['to']
C=prev
if C>B: FAIL.append(f'intraday rounds end {C} past B {B}')
STEP={'TR':10000,'PMSW':1000,'PCS':5000,'BAL':5000,'INIT':45000,'P42':10000,'FAM':10000,'VEN':2000}
def refetch_round(r):
  inv=f'{D}/seg/invalid'; os.makedirs(inv,exist_ok=True)
  for s in [s for s in M['segs'] if s['round']==r['name']]:
    shutil.move(f"{D}/seg/{s['file']}",f"{inv}/{s['file']}.{int(time.time())}")
    flt={'address':s['addresses'] if len(s['addresses'])>1 or s['family'] in ('TR','P42','FAM','VEN','PCS') else s['addresses'][0]}
    if s['topics'] is not None: flt['topics']=s['topics']
    L,eps=rpc.logs(flt,s['from'],s['to'],STEP[s['family']]); s['sha256']=write_seg(f"{D}/seg/{s['file']}",L); s['n']=len(L); s['endpoints']=eps; s['fetchedAt']=now(); s['refetched']=s.get('refetched',0)+1
  r['fromHeader']=rpc.header(r['from']); r['toHeader']=rpc.header(r['to'])
joins=[]
for attempt in range(3):
  bad=[]
  for i,r in enumerate(R_):
    hf=rpc.header(r['from']); ht=rpc.header(r['to'])
    ok=hf['hash']==r['fromHeader']['hash'] and ht['hash']==r['toHeader']['hash']
    pj=None
    if i>0: pj=(hf['parentHash']==rpc.header(R_[i-1]['to'])['hash'])
    joins.append({'attempt':attempt,'round':r['name'],'from':r['from'],'to':r['to'],'fromHashOk':hf['hash']==r['fromHeader']['hash'],'toHashOk':ht['hash']==r['toHeader']['hash'],'parentJoinOk':pj})
    if not ok or pj is False: bad.append(r)
  if not bad: break
  for r in bad: print('REFETCH round',r['name'],flush=True); refetch_round(r)
else: FAIL.append('boundary hash mismatch persists after 3 refetches')
# boundary blocks: every stored log at a round boundary block must carry the canonical blockHash
bh={}
for r in R_:
  bh[r['from']]=r['fromHeader']['hash']; bh[r['to']]=r['toHeader']['hash']
# tail
tail=None
if not NOTAIL and C<B:
  t1=time.time(); keys=collections.defaultdict(set)
  for s in M['segs']: keys[(s['family'],json.dumps(s['topics']))].update(s['addresses'])
  hx=rpc.header(C+1); hc=rpc.header(C); fin=rpc.header('finalized')
  tail={'name':'tail','kind':'tail','from':C+1,'to':B,'fetchStart':now(),'finalizedAtFetch':fin['number'],'fromHeader':hx,'toHeader':rpc.header(B),
        'parentJoinOk':hx['parentHash']==hc['hash'],'state':'fetching'}
  if not tail['parentJoinOk']: FAIL.append('tail parent join mismatch')
  bh[C+1]=hx['hash']; bh[B]=tail['toHeader']['hash']
  M['segs']=[s for s in M['segs'] if s['round']!='tail']
  c0=sum(rpc.calls.values())
  for (f,tj),ads in sorted(keys.items()):
    topics=json.loads(tj); ads=sorted(ads)
    for gi in range(0,len(ads),10):
      g=ads[gi:gi+10]; flt={'address':g if len(g)>1 or f in ('TR','P42','FAM','VEN','PCS') else g[0]}
      if topics is not None: flt['topics']=topics
      L,eps=rpc.logs(flt,C+1,B,STEP[f]); fn=f"{f}-tail-{gi//10:04d}-{C+1}-{B}.jsonl.gz"
      M['segs'].append({'file':fn,'family':f,'addresses':g,'topics':topics,'from':C+1,'to':B,'n':len(L),'sha256':write_seg(f'{D}/seg/{fn}',L),'round':'tail','fetchedAt':now(),'endpoints':eps})
  tail.update(state='done',fetchEnd=now(),secs=round(time.time()-t1),calls=sum(rpc.calls.values())-c0)
  M['rounds']=[r for r in M['rounds'] if r['name']!='tail']+[tail]
# per-stream coverage proof + dedupe + raw-set hashes
cov=collections.defaultdict(list); fam_of={}
for s in M['segs']:
  for ad in s['addresses']: k=skey(ad,s['topics']); cov[k].append((s['from'],s['to'])); fam_of[k]=s['family']
gaps=ovl=0; badk=[]
for k,iv in cov.items():
  iv.sort(); st=M['OS'] if fam_of[k]=='INIT' else A; p=st-1
  for x,y in iv:
    if x>p+1: gaps+=1; badk.append((k,'gap',p+1,x-1))
    elif x<=p: ovl+=1; badk.append((k,'overlap',x,p))
    p=max(p,y)
  if p!=B: badk.append((k,'end',p,B)); gaps+=1
if gaps or ovl: FAIL.append(f'coverage: {gaps} gaps/short ends, {ovl} overlaps; first {badk[:5]}')
fam_keys=collections.defaultdict(set); dups=0; bhbad=0; outside=0; famn=collections.Counter()
for s in M['segs']:
  seen=set()
  for line in read_seg(f"{D}/seg/{s['file']}"):
    l=json.loads(line); b=int(l['blockNumber'],16); kk=(l['transactionHash'].lower(),int(l['logIndex'],16))
    if not (s['from']<=b<=s['to']): outside+=1
    if b in bh and l['blockHash']!=bh[b]: bhbad+=1
    if kk in fam_keys[s['family']] and s['family'] not in ('FAM','VEN'): dups+=1
    fam_keys[s['family']].add(kk)
if outside: FAIL.append(f'{outside} logs outside their segment range')
if bhbad: FAIL.append(f'{bhbad} boundary-block logs with non-canonical blockHash')
raw={f:{'count':len(v),'keySha256':keyhash(v)} for f,v in sorted(fam_keys.items())}
allk=set().union(*fam_keys.values()) if fam_keys else set()
calls_rounds=sum(r.get('rpc',{}).get('totalCalls',0) for r in R_)
M['merged']={'at':now(),'S':S,'E':E,'A':A,'B':B,'C':C,'tiling':tiling,'joins':joins,'streams':len(cov),'gaps':gaps,'overlaps':ovl,
  'dupKeysWithinFamily':dups,'rawSet':raw,'rawSetAll':{'count':len(allk),'keySha256':keyhash(allk)},'mergeRpc':rpc.stats(),
  'callsIntradayRounds':calls_rounds,'callsMergeAndTail':sum(rpc.calls.values()),'secs':round(time.time()-T0),'fail':FAIL}
M['status']=('dry_verified' if DRY else 'merged') if not FAIL else 'merge_failed'; M['verified']=not FAIL
save_manifest(day,M)
print(json.dumps({k:v for k,v in M['merged'].items() if k!='joins'},indent=1))
print('MERGE',M['status'],'secs',M['merged']['secs']); sys.exit(1 if FAIL else 0)
