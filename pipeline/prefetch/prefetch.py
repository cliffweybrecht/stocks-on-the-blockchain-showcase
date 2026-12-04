#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""base-prefetch/prefetch.py DAY ROUND --to N|finalized [--lag L] [--fam TR,PMSW,PCS,BAL,INIT,P42,FAM,VEN] [--sim-at TEXT] [--limit-groups K]
Fetches one intraday round [x, to] of every pre-fetchable eth_getLogs stream of the Base nightly for ET day DAY, where
x = previous round's end + 1 (first round: the day's first block A, resolved with the nightly's own blocks.first_at_or_after).
Streams first seen in this round are back-filled from the family start (A; INIT: the overlay start OS) so every stream
covers [start, to] contiguously. Hard rule: to <= finalized - lag (checked against the live 'finalized' tag even for replays).
Raw node log objects go to segment files store/DAY/seg/*.jsonl.gz; ranges, boundary block hashes, fetch times, endpoints
and call counts go to store/DAY/manifest.json. Chunks are PROVISIONAL until merge.py resolves [A,B] after close.
Reads live registries read-only (universe.json, known_pools.json, cp_class.json, fix/codesize-cache.json, fix/propamm_venues.json)."""
import json,gzip,os,sys,time,argparse,hashlib,collections,datetime
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from common import *
ap=argparse.ArgumentParser(); ap.add_argument('day'); ap.add_argument('round'); ap.add_argument('--to',required=True)
ap.add_argument('--lag',type=int,default=int(os.environ.get('BPF_LAG','300'))); ap.add_argument('--fam',default='TR,PMSW,PCS,BAL,INIT,P42,FAM,VEN')
ap.add_argument('--sim-at',default=None); ap.add_argument('--limit-groups',type=int,default=0); ap.add_argument('--start',type=int,default=None)
a=ap.parse_args(); day=a.day; FAMS=a.fam.split(','); rpc=Rpc(); T0=time.time()
os.makedirs(f'{sdir(day)}/seg',exist_ok=True)
M=load_manifest(day)
if M is None:
  from datetime import datetime as DT,timedelta; from zoneinfo import ZoneInfo
  d=DT.fromisoformat(day).replace(tzinfo=ZoneInfo('America/New_York')); S=int(d.timestamp()); E=int((d+timedelta(days=1)).timestamp())
  if a.start is not None: A=a.start   # dry-run only (never for a row)
  else:
    sys.path.insert(0,R); import blocks   # the nightly's own resolver (first block with ts >= S)
    A=blocks.first_at_or_after(S,wait=False)
  M={'day':day,'chain':8453,'S':S,'E':E,'A_provisional':A,'OS':max(51000000,A-2400000),'rounds':[],'segs':[],'status':'provisional',
     'note':'chunks are provisional until merge.py resolves [A,B] after close with blocks.day_range'}
  save_manifest(day,M)
A=M['A_provisional']; OS=M['OS']
def _fin(e):
  try: return rpc.post({'jsonrpc':'2.0','id':1,'method':'eth_getBlockByNumber','params':['finalized',False]},eps=[e])[1]['result']
  except Exception: return None
fins=[b for b in (_fin(e) for e in EPS) if b]   # 'finalized' asked of every endpoint; the LOWEST wins (publicnode lags base.org)
if not fins: sys.exit('no endpoint answered finalized')
fin={'number':min(int(b['number'],16) for b in fins),'perEndpoint':sorted(int(b['number'],16) for b in fins)}; maxto=fin['number']-a.lag
to=maxto if a.to=='finalized' else int(a.to)
if to>maxto: sys.exit(f'REFUSE: to={to} > finalized({fin["number"]})-lag({a.lag})={maxto}')
done_rounds=[r for r in M['rounds'] if r.get('state')=='done' and r['kind']=='intraday']
rr=[r for r in M['rounds'] if r['name']==a.round]
if rr and rr[0].get('state')=='done': sys.exit(f'round {a.round} already done')
x=(done_rounds[-1]['to']+1) if done_rounds else A
if to<x: sys.exit(f'nothing to fetch: to {to} < x {x}')
# coverage so far per key (from done rounds' segments; this round's done segments count for resume)
cov=collections.defaultdict(list)
for s in M['segs']:
  for ad in s['addresses']: cov[skey(ad,s['topics'])].append((s['from'],s['to']))
def covered_to(k):
  r=sorted(cov.get(k,[])); 
  return r[-1][1] if r else None
def tr_logs():
  for s in M['segs']:
    if s['family']=='TR':
      for line in read_seg(f"{sdir(day)}/seg/{s['file']}"): yield json.loads(line)
U=sorted({u.lower() for u in json.load(open(f'{R}/universe.json'))}); UNI=set(U)
def fam_spec(f):
  """-> (topics, step, addresses, family start)"""
  if f=='TR': return [TRANSFER],10000,U,A                    # tr.py: universe tokens, Transfer, step 10000
  if f=='PMSW': return [SING],1000,[PM],A                    # singscan.py
  if f=='PCS': return [SING],5000,PCS,A                      # extra.py
  if f=='BAL': return [BALT],5000,[BAL],A                    # extra.py
  if f=='INIT': return [INIT],45000,[PM],OS                  # discover_v2.py OS..B
  KN=json.load(open(f'{R}/known_pools.json')); C=json.load(open(f'{R}/cp_class.json'))
  cps=set(); net=collections.Counter()
  for l in tr_logs():
    t=l['topics']
    if len(t)<3: continue
    fa='0x'+t[1][-40:]; ta='0x'+t[2][-40:]; cps.add(fa); cps.add(ta)
    if l['address'].lower() in UNI and t[0]==TRANSFER:
      v=int(l['data'],16) if len(l['data'])>2 else 0; net[(l['transactionHash'],fa)]-=v; net[(l['transactionHash'],ta)]+=v
  P42=sorted(x for x in cps if (x in KN and len(x)==42) or (x in C and C[x][0] and C[x][1] and (C[x][0] in UNI or C[x][1] in UNI)))
  if f=='P42': return None,10000,P42,A                       # fetchpools.py: all logs of 42-pools that moved stock (classified so far)
  ntx=collections.Counter(x for (tx,x),v in net.items() if v)
  POOLS=set(P42)|{k for k in KN if len(k)==42}; SG={PM,PCS[0],'0x'+'0'*40}
  cp=sorted(x for x in ntx if x not in POOLS and x not in SG and x not in UNI)
  code=json.load(open(f'{R}/fix/codesize-cache.json'))
  PC=f'{STORE_ROOT}/codesize-private.json'; pc=json.load(open(PC)) if os.path.exists(PC) else {}
  todo=[x for x in cp if x not in code and x not in pc]
  for i in range(0,len(todo),50):   # getCode only for addresses the live cache lacks (extra calls, counted)
    ch=todo[i:i+50]; ep,j=rpc.post([{'jsonrpc':'2.0','id':n,'method':'eth_getCode','params':[x,'latest']} for n,x in enumerate(ch)])
    m={y['id']:y.get('result') for y in j}
    for n,x in enumerate(ch):
      if m.get(n) is not None: pc[x]=(len(m[n])-2)//2
  if todo: t=PC+'.tmp'; json.dump(pc,open(t,'w')); os.replace(t,PC)
  cs=lambda x: code.get(x,pc.get(x,0)) or 0
  contracts=[x for x in cp if cs(x)>0]
  if f=='FAM': return [FAM],10000,contracts,A                # propamm_discover_v2.py famlogs (family events at stock-flow contracts)
  KNOWN=[v.lower() for v in json.load(open(f'{R}/fix/propamm_venues.json'))]
  VEN=sorted({x for x in contracts if ntx[x]>=5 and cs(x)==20025}|set(KNOWN))
  if f=='VEN': return None,2000,VEN,A                        # propamm_v2.py: all logs of venues
rnd={'name':a.round,'kind':'intraday','from':x,'to':to,'lag':a.lag,'finalizedAtFetch':fin['number'],'finalizedPerEndpoint':fin['perEndpoint'],'simulatedAt':a.sim_at,
     'fetchStart':datetime.datetime.now().astimezone().isoformat(timespec='seconds'),'state':'fetching'}
hx=rpc.header(x); ht=rpc.header(to); rnd['fromHeader']=hx; rnd['toHeader']=ht
M['rounds']=[r for r in M['rounds'] if r['name']!=a.round]+[rnd]; save_manifest(day,M)
fstats={}
for f in FAMS:
  topics,step,addrs,fstart=fam_spec(f)
  old=[ad for ad in addrs if covered_to(skey(ad,topics))==x-1]
  new=[ad for ad in addrs if covered_to(skey(ad,topics)) is None]
  odd=[ad for ad in addrs if ad not in old and ad not in new]
  if odd:   # covered past x-1 already = resumed round (this round's segment written) -> skip; anything else is a gap -> abort
    bad=[ad for ad in odd if covered_to(skey(ad,topics))!=to]
    if bad: sys.exit(f'coverage gap for {f} {bad[:3]}')
  groups=[(old[i:i+10],x) for i in range(0,len(old),10)]+[(new[i:i+10],fstart) for i in range(0,len(new),10)]
  if a.limit_groups: groups=groups[:a.limit_groups]
  t1=time.time(); n=0; c0=sum(rpc.calls.values())
  for gi,(g,st) in enumerate(groups):
    flt={'address':g if len(g)>1 or f in('TR','P42','FAM','VEN','PCS') else g[0]}
    if topics is not None: flt['topics']=topics
    L,eps=rpc.logs(flt,st,to,step)
    fn=f"{f}-{a.round}-{gi:04d}-{st}-{to}.jsonl.gz"; sha=write_seg(f'{sdir(day)}/seg/{fn}',L)
    seg={'file':fn,'family':f,'addresses':[ad.lower() for ad in g],'topics':topics,'from':st,'to':to,'n':len(L),'sha256':sha,'round':a.round,
         'fetchedAt':datetime.datetime.now().astimezone().isoformat(timespec='seconds'),'endpoints':eps}
    M['segs'].append(seg); n+=len(L)
    for ad in g: cov[skey(ad,topics)].append((st,to))
    if gi%20==0: save_manifest(day,M); print(f'  {f} group {gi+1}/{len(groups)} logs {n} {round(time.time()-t1)}s',flush=True)
  fstats[f]={'addresses':len(addrs),'groups':len(groups),'newStreams':len(new),'logs':n,'calls':sum(rpc.calls.values())-c0,'secs':round(time.time()-t1)}
  print('FAMILY',f,fstats[f],flush=True); save_manifest(day,M)
rnd.update(state='done',fetchEnd=datetime.datetime.now().astimezone().isoformat(timespec='seconds'),secs=round(time.time()-T0),families=fstats,rpc=rpc.stats())
M['rounds']=[r for r in M['rounds'] if r['name']!=a.round]+[rnd]; save_manifest(day,M)
print('ROUND_DONE',day,a.round,x,to,'calls',rnd['rpc']['totalCalls'],'errors',rnd['rpc']['totalErrors'],'secs',rnd['secs'])
