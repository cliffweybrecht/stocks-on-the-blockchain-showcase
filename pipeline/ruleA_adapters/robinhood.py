# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
# Robinhood Chain Nov 9 (or DAY): PMM fills (already in the row) + self-trade rule A, exact per-execution USD. Staging only; reads Hoodie's files read-only.
import json,gzip,sys,os,collections as C,hashlib,copy,datetime,re,resource,bisect
sys.path.insert(0,WS+'/selftrade'); sys.path.insert(0,WS+'/selftrade/adapters')
import selftrade as ST; from evmcommon import *
sys.path.insert(0,WS+'/selftrade/guard'); import ruleA_guard as G   # rule-A hardening 2026-11-11 (no change to the rule or removed USD)
D=sys.argv[1] if len(sys.argv)>1 else '2026-11-09'
RB=f'{WS}/rh-bf/rebuild/{D}/'; PW=f'{WS}/rh-bf/pmm/work/{D}/'; OUT=os.environ.get('OUT',WS+'/backfill-final/selftrade-A/robinhood/')
mem=lambda:resource.getrusage(resource.RUSAGE_SELF).ru_maxrss//1024
SRC=os.environ.get('SRC',f'{WS}/nightly-final/robinhood/{D}.json')   # landed row (PMM fills included)
raw0=open(SRC).read(); row=json.loads(raw0)
TOKS={a['address'].lower() for a in row['assets']}
PM='0x8366a39cc670b4f9bb4a4bd2a9a8fa2a8c5cb8c2'
EK='0x00000000000014aa86c5d3c41765bb24e11bd701'
# PancakeSwap Infinity (rule-A extension, 2026-11-11): dexId 'pcs-infinity-initialize:<manager>' pools are singleton pools on a manager
# (swap logs on the manager, topic PCSINF) but the tokens move through that manager's Vault, so the Vault is the rule-A venue (like the v4 PoolManager).
# Vaults were identified from the data: the Vault has stock Transfers in every Swap tx of its manager (Nov 9: 8798/8798 and 1037/1037; Nov 10: 7718/7718 and 995/995).
INFV={'0xee04c68742e6bf434be8039580d2e89bbe55bc6f':'0x4f922d5b15e6691e0469663e4f5c4177f23c5faf',   # PancakeSwap Infinity CL PoolManager -> Vault
      '0xd01c774d4a66408326bc65728ac5ae5aaf004032':'0xfe7e25de55e5cbbecccb661f3679f873f72b9b0d'}   # second Infinity-style manager (dexId pcs-infinity-initialize; recount_k calls it orvex-v4) -> Vault
PCSINF='0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237'; V4SW='0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'
INFVS=set(INFV.values()); MGRV={}   # MGRV: manager -> vault actually used by counted pools in this row
PEREXEC=('pmm','pons','metric','lb-')   # valued per execution from fill-level Transfer legs
VEN=set(k.lower() for k in json.load(open(RB+'pools-all.json'))); KIND={}; VOFPOOL={}; PMS=set()
for a in row['assets']:
  for p in a['pools']:
    pa=p['pairAddress'].lower(); dx=p['dexId']
    if dx.startswith('v4-initialize:'): v=dx.split(':')[1].lower(); PMX=v; PMS.add(v)
    elif dx.startswith('pcs-infinity-initialize:'): m=dx.split(':')[1].lower(); v=INFV.get(m); MGRV[m]=v   # None if an unknown manager -> G1 'no venue mapping' BLOCK
    elif dx.startswith('ekubo'): v=pa.split('-')[0]
    elif len(pa)==42: v=pa
    else: v=None
    if v: VEN.add(v); VOFPOOL[pa]=v
    if dx=='pmm': KIND[pa]='mm'
for e in row.get('excludedPools') or []:
  pa=(e.get('pairAddress') or '').lower()
  if len(pa)==42: VEN.add(pa)
print('v4 PoolManager from row',PMX,flush=True); PM=PMX
SWT={'0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f','0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237',
 '0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83','0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822','0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b',
 '0xc528cda9e500228b16ce84fadae290d9a49aecb17483110004c5af0a07f6fd73','0x9734819749a91fc3be03ea83205f924ee08479bd3f0da48efc91d94d050cac1e','0xcad09799f755048f0fd388c6b2fcc8e0cebefd15756c6903522cc2a95f661f70',
 '0xad7d6f97abf51ce18e17a38f4d70e975be9c0708474987bb3e26ad21bd93ca70','0x30a15dc06198e889b796eec7ac2b0eb2fc80ed538ddb534d5957e8ee977fd898','0xec36bf571f136799e8dc0b0b8bea4b04d8bd3d43de838aab0d5fc21d4cbfc455',
 '0x8113d738abdcb6b38357e9d53a54a7157861a09031b453651f0fe7fe151f59df','0x94828ef2a4522ef87a2b6e4888550121212246d1a5b67ae9e967ce88210742ea','0x2b2a3235899b710d8c8736a97363ef9ece6c10d7f54ef0b1090117aff3b3928b'}
EXE=set(); V4PID=C.defaultdict(set); INFTX=C.defaultdict(set)   # V4PID: v4 pool id -> manager(s) with a Swap (guard G1 only)
for l in stream_logs(RB+f'logs-{D}.json.gz'):
  if l['topics'][0] in SWT: EXE.add((l['transactionHash'],l['address'].lower()))
  if l['topics'][0] in (V4SW,PCSINF) and len(l['topics'])>1: V4PID[l['topics'][1].lower()].add(l['address'].lower())
  if l['topics'][0] in (V4SW,PCSINF) and l['address'].lower() in INFV: EXE.add((l['transactionHash'],INFV[l['address'].lower()])); INFTX[INFV[l['address'].lower()]].add(l['transactionHash'])
for l in stream_logs(RB+f'ekubo-{D}.json.gz','item'): EXE.add((l['tx'],EK))
for a in row['assets']:
  for p in a['pools']:
    if p['dexId'].startswith(PEREXEC) and len(p['pairAddress'])==42: EXE.add(('*',p['pairAddress'].lower()))
print('venues',len(VEN),'executions',len(EXE),flush=True)
# ---- guard G1: every counted row pool must be visible to rule A (venue in VEN with >= 1 execution) ----
EXV={v for (tx,v) in EXE}; GENT=[]
for x in row['assets']:
  for p in x['pools']:
    pa=p['pairAddress'].lower(); dx=p['dexId']; v=VOFPOOL.get(pa); e=dict(pool=pa,token=x['address'].lower(),usd=p.get('volume24hUsd') or 0,dex=dx,venue=v)
    if v is None: e.update(inVen=False,hasExec=False)
    elif dx.startswith('v4-initialize:'): e.update(inVen=v in VEN and v==PM,hasExec=v in V4PID.get(pa,()))
    elif dx.startswith('pcs-infinity-initialize:'): e.update(inVen=v in VEN and v in INFVS,hasExec=dx.split(':')[1].lower() in V4PID.get(pa,()) and (('*',v) in EXE or v in EXV))   # swap on the manager AND the Vault is a rule-A venue   # rh.py values v4 drops at the single PM
    else: e.update(inVen=v in VEN,hasExec=v in EXV)
    GENT.append(e)
GERR,GCOV=G.coverage('robinhood',GENT); GCOV['v4Managers']=sorted(PMS); del GENT
if len(PMS)>1: GERR.append(f'G1 {len(PMS)} v4 PoolManagers in row; adapter values v4 at one ({PM})')
print('guard G1',json.dumps({k:v for k,v in GCOV.items() if k!='uncoveredList'}),flush=True)
if os.environ.get('STAGE')=='coverage': print(json.dumps(GCOV['uncoveredList'][:40],indent=1)); sys.exit(0 if not GERR else 4)
LG=ST.Legs(VEN,KIND,EXE)
def tr():
  with gzip.open(PW+'stockxfer.json.gz','rb') as f:
    for tok,fr,to,v,tx,b,i in ijson.items(f,'item'):
      v=int(v)
      if v and tok.lower() in TOKS: yield tok.lower(),fr.lower(),to.lower(),v,tx,int(b),int(i)
net,blk=net_groups(tr())
BA,BB=row['onchainRecount']['blocks'][:2]; S0=1794200400 if D=='2026-11-09' else None
SPB=86400/(BB-BA)
# guard: each Infinity Vault must actually carry the stock flows of its manager's swaps (identification check; <99% -> BLOCK)
VSEEN=C.defaultdict(set)
for (tx,tok),c in net.items():
  for v in INFVS:
    if c.get(v): VSEEN[v].add(tx)
for m,v in MGRV.items():
  if v is None: continue
  n=len(INFTX[v]); k=len(INFTX[v]&VSEEN[v]); GCOV.setdefault('infinityVaultCheck',{})[m]=dict(vault=v,managerSwapTxs=n,withVaultStockFlow=k)
  if n and k<0.99*n: GERR.append(f'G1 Infinity vault {v} has stock flow in only {k}/{n} swap txs of manager {m}')
for (tx,tok),c in net.items(): LG.from_net(tx,tok,(blk[tx]-BA)*SPB,dict(c))
del net; LG.EX=None; del EXE
flagged,drops=ST.evaluate(LG)
print('legs',len(LG.L),'flagged cells',len(flagged),'drops',len(drops),'mem',mem(),flush=True)
RP={}
for a in row['assets']:
  for p in a['pools']: RP.setdefault(VOFPOOL.get(p['pairAddress'].lower(),p['pairAddress'].lower()),[]).append((a['symbol'],p['dexId'][:24],p.get('volume24hUsd'),(p.get('volumeMethod') or '')[:40]))
FV=C.Counter()
for (w,t,v,tx,sh) in drops: FV[(v,KIND.get(v,'pool'))]+=1
for (v,k),n in FV.most_common(): print(v,k,n,RP.get(v,'not-in-row')[:2])
if os.environ.get('STAGE')=='flags': sys.exit()
# ---- exact per-execution USD (mirrors: recount_k.py usd_of() with USDG_K for swap-log pools; pmm4.py per-execution records for PMM/custom venues) ----
KU=json.load(open(PW+'usdg_k.json'))['k']; A,B=BA,BB; nb=24; bw=(B-A+1)/nb
def hidx(b): return min(nb-1,max(0,int((b-A)/bw)))
ev=[[0,0] for _ in range(nb)]
for x in json.load(gzip.open(RB+f'eth-{D}.json.gz','rt')):
  w=words(x['d']); a0=abs(s256(w[0]))/1e18; a1=abs(s256(w[1]))/1e6; i=min(nb-1,int((x['b']-A)/bw)); ev[i][0]+=a1; ev[i][1]+=a0
dayeth=sum(v[0] for v in ev)/sum(v[1] for v in ev); ethp=[(v[0]/v[1] if v[1] else dayeth)*KU[i] for i,v in enumerate(ev)]
PR=json.load(open(PW+'prices.json')); KDAY=sum(KU)/len(KU)
HP={t:{int(h):v*KU[int(h)] for h,v in hb.items()} for t,hb in PR['hprice'].items()}; DP={t:v*KDAY for t,v in PR['price'].items()}
oc=json.load(open(RB+'onchain_meta.json')); DEC=oc['dec']; meta=json.load(open(RB+'meta.json')); V4INIT=json.load(open(RB+'v4init.json'))
USDG='0x5fc5360d0400a0fd4f2af552add042d716f1d168'; WETH='0x0bd7d308f8e1639fab988df18a8011f41eacad73'; NATIVE='0x'+'0'*40
def tokens_for(pool):
  if len(pool)==42:
    t=oc['pairs'].get(pool)
    if t and t[0] and t[1]: return t[0].lower(),t[1].lower()
  if pool in V4INIT: return tuple(V4INIT[pool])
  m=meta.get(pool)
  if m: return tuple(sorted([m['base']['address'],m['quote']['address']]))
  return None
def swap_usd(tk,b,r0,r1):
  x0=r0/10**DEC[tk[0]]; x1=r1/10**DEC[tk[1]]
  if USDG in tk: return (x0 if tk[0]==USDG else x1)*KU[hidx(b)]
  if tk[0] in (WETH,NATIVE) or tk[1] in (WETH,NATIVE): return (x0 if tk[0] in (WETH,NATIVE) else x1)*ethp[hidx(b)]
  t,x=(tk[0],x0) if tk[0] in DP else (tk[1],x1)
  p=HP.get(t,{}).get(hidx(b)); return x*(p if p is not None else DP[t])
FV42={v for (w,t,v) in flagged if KIND.get(v,'pool')=='pool' and len(v)==42 and v!=PM and v!=EK and v not in INFVS}
PE=C.defaultdict(float); PES=C.defaultdict(float)
EXF=json.load(gzip.open(os.environ.get('EXF',f'{WS}/selftrade/work/rh-ex-{D}.json.gz'),'rt'))
for e in EXF['executions']: PE[(e['tx'],e['v'],e['t'])]+=e['usd']; PES[(e['v'],e['t'])]+=e['usd']
PEV={e['v'] for e in EXF['executions']}
RV={}; RVP={}
for x in row['assets']:
  for p in x['pools']: RV[(p['pairAddress'].lower(),x['address'].lower())]=p['volume24hUsd']; RVP.setdefault(p['pairAddress'].lower(),[]).append(x['address'].lower())
PU=C.defaultdict(float); PN=C.Counter(); V4S=C.defaultdict(list)   # v4: tx -> [(pid, tokens, usd)]
V4V={PM}|INFVS; dtx_pm={tx for (w,t,v,tx,sh) in drops if v in V4V}; MGRS={PM:PM}; MGRS.update({m:INFV[m] for m in INFV})   # manager address -> venue that carries its tokens
for l in stream_logs(RB+f'logs-{D}.json.gz'):
  a=l['address'].lower(); t0=l['topics'][0]
  if a in FV42 and a not in PEV:
    w=words(l['data']); b=int(l['blockNumber'],16)
    if t0 in ('0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822','0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b','0x2b2a3235899b710d8c8736a97363ef9ece6c10d7f54ef0b1090117aff3b3928b'):
      i0,i1,o0,o1=(int(x,16) for x in w[:4]); r0,r1=abs(i0-o0),abs(i1-o1)
    elif t0 in ('0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'): r0,r1=abs(s256(w[0])),abs(s256(w[1]))
    else: continue
    PU[(l['transactionHash'],a)]+=swap_usd(tokens_for(a),b,r0,r1); PN[a]+=1
  elif a in MGRS and (t0==V4SW if a==PM else t0 in (V4SW,PCSINF)) and l['transactionHash'] in dtx_pm:
    pid=l['topics'][1].lower(); tk=tokens_for(pid); w=words(l['data']); b=int(l['blockNumber'],16)
    if tk: V4S[l['transactionHash']].append((pid,tk,swap_usd(tk,b,abs(s256(w[0])),abs(s256(w[1]))),MGRS[a]))
# v4 pools touched: full-day per-swap recompute to validate against the row
PIDS={pid for xs in V4S.values() for pid,tk,u,ven in xs}; INFP={pa for (pa,tok),u in RV.items() if pa in VOFPOOL and VOFPOOL[pa] in INFVS}; PIDALL=PIDS|INFP   # Infinity pools are always recomputed too (info only: audit.infinityValuation)
PIDU=C.Counter(); PIDN=C.Counter()
if PIDALL:
  for l in stream_logs(RB+f'logs-{D}.json.gz'):
    if l['address'].lower() in MGRS and (l['topics'][0]==V4SW if l['address'].lower()==PM else l['topics'][0] in (V4SW,PCSINF)) and l['topics'][1].lower() in PIDALL:
      pid=l['topics'][1].lower(); w=words(l['data']); PIDU[pid]+=swap_usd(tokens_for(pid),int(l['blockNumber'],16),abs(s256(w[0])),abs(s256(w[1]))); PIDN[pid]+=1
val={}
for a in FV42:
  if a in PEV:
    for tok in RVP.get(a,[]): s=round(PES.get((a,tok),0),2); rv=RV[(a,tok)]; val[f'{a}:{tok}']=dict(recomputed=s,row=rv,match=abs(s-(rv or 0))<=0.01,how='pmm4 per-execution')
  else:
    s=round(sum(u for (tx,p),u in PU.items() if p==a),2); rv=[RV[(a,t)] for t in RVP.get(a,[])]
    val[a]=dict(recomputed=s,row=rv[0] if len(rv)==1 else rv,swaps=PN[a],match=len(rv)==1 and abs(s-rv[0])<=0.01,how='recount_k swap')
for pid in PIDS:
  rv=[RV[(pid,t)] for t in RVP.get(pid,[])]; s=round(PIDU[pid],2)
  val[pid]=dict(recomputed=s,row=rv[0] if len(rv)==1 else rv,swaps=PIDN[pid],match=len(rv)==1 and abs(s-rv[0])<=0.01,how='recount_k v4 swap')
INFVAL={}
for pid in INFP:
  rv=[RV[(pid,t)] for t in RVP.get(pid,[])]; s=round(PIDU[pid],2)
  INFVAL[pid]=dict(recomputed=s,row=rv[0] if len(rv)==1 else rv,swaps=PIDN[pid],match=len(rv)==1 and abs(s-rv[0])<=0.01)
print('infinity valuation',sum(x['match'] for x in INFVAL.values()),'/',len(INFVAL),'match the row to $0.01',flush=True)
for (w,t,v) in flagged:
  if KIND.get(v)=='mm':
    s=round(PES.get((v,t),0),2); rv=RV.get((v,t)); val[f'{v}:{t}']=dict(recomputed=s,row=rv,match=rv is not None and abs(s-rv)<=0.01,how='pmm4 per-execution')
EXCLV={(e.get('pairAddress') or '').lower():(e.get('reason') or '') for e in row.get('excludedPools') or []}
for a,x in val.items():
  if not x['match'] and x['row']==[] and a in EXCLV:
    x['notCountedInRow']='excluded in row: '+EXCLV[a]; x['match']=True
bad={a:x for a,x in val.items() if not x['match']}
print('validation',len(val)-len(bad),'/',len(val),'bad',bad,flush=True)
badpool={a.split(':')[0] for a in bad}
def usd_of(tx,v,tok):
  if v in PEV: return 0.0 if f'{v}:{tok}' in bad or (v,tok) not in RV else PE.get((tx,v,tok),0.0)   # venue/token not counted in the row -> nothing to remove
  if v in V4V: return sum(u for pid,tk,u,ven in V4S.get(tx,[]) if ven==v and tok in tk and pid not in bad and (pid,tok) in RV)
  if v in bad: return 0.0
  return PU.get((tx,v),0.0) if (v,tok) in RV else 0.0
def cross_of(tx,v,tok):   # 2026-12-03 cross-asset fix: two-stock pool whose counted volume is booked to the other token
  if KIND.get(v)=='mm': return []
  if v in PEV:   # per-execution (custom/metric/lb) venue listed under exactly one other token: that token's counted execution in this tx
    if (v,tok) in RV: return []
    ys=[y for y in RVP.get(v,[]) if y!=tok]
    return [(v,ys[0],PE.get((tx,v,ys[0]),0.0))] if len(ys)==1 and f'{v}:{ys[0]}' not in bad else []
  if v in V4V:
    out=[]
    for pid,tk,u,ven in V4S.get(tx,[]):
      if ven!=v or tok not in tk or pid in bad or (pid,tok) in RV: continue
      y=tk[0] if tk[1]==tok else tk[1]
      if (pid,y) in RV: out.append((pid,y,u))
    return out
  if v in bad or (v,tok) in RV: return []
  ys=[y for y in RVP.get(v,[]) if y!=tok]
  return [(v,ys[0],PU.get((tx,v),0.0))] if len(ys)==1 else []
usd_any=lambda tx,v,tok: usd_of(tx,v,tok) or sum(u for _,_,u in cross_of(tx,v,tok))
audit,rem=ST.apply(flagged,drops,usd_of,dict(chain='robinhood',day=D,blocks=[BA,BB],baseRow=dict(file=SRC,sha256=hashlib.sha256(raw0.encode()).hexdigest(),combined24hUsd=row['combined24hUsd']),kind=KIND,validation=val),cross_of=cross_of)
audit.pop('kind')
# ---- guards G2/G3 (report; G2 blocks). Counted venue = a venue that values >= 1 counted row pool. ----
CNTV={VOFPOOL.get(p['pairAddress'].lower(),p['pairAddress'].lower()) for x in row['assets'] for p in x['pools'] if (p.get('volume24hUsd') or 0)>0}
# ---- 2026-12-01 (Hoodie, guard-only; rule A, legs, removed USD and the row are untouched) ----
# Rule A treats every stock transfer to/from a transfer-flow venue (custom/metric/PMM, passed as ('*',venue)) as a leg, including LP deposits/withdrawals and
# one-sided forwards that pmm4 correctly does NOT count as executions. A wallet cycling equal deposits/withdrawals can therefore be flagged while its counted USD
# is $0 (G2 false BLOCK on 2026-11-29/30). Here a drop on a PEV venue is classified 'non-execution' only when the venue's exact on-chain token flow in that tx is
# provably not two-sided (same rule as pmm4: needs tokens in AND out, no token on both sides). A zero-removal cell is explained only if ALL its txs are so classified
# (and none is a counted execution); anything else still BLOCKS. Cells that DO remove USD but also contain such legs are reported (G2i, WARN) for review.
def _nonexec_flows(need):
  net=C.defaultdict(C.Counter)
  if not need: return {}
  for k in range(BA//250000,BB//250000+1):
    fn=f'{WS}/rh-bf/pmm/cache/xv_{k}.json.gz'
    if not os.path.exists(fn): continue
    for x in json.load(gzip.open(fn))['logs']:
      if x['tx'] in need_tx and BA<=x['b']<=BB:
        if (x['tx'],x['t']) in need: net[(x['tx'],x['t'])][x['a']]+=int(x['v'])
        if (x['tx'],x['f']) in need: net[(x['tx'],x['f'])][x['a']]-=int(x['v'])
  r={}
  for key in need:
    nt={t:n for t,n in net.get(key,{}).items() if n}
    tin={t for t,n in nt.items() if n>0}; tout={t for t,n in nt.items() if n<0}
    r[key]=bool(nt) and not (tin and tout and not tin&tout)   # True = provably not a two-sided execution
  return r
need={(tx,v) for (w,t,v,tx,sh) in drops if v in PEV and (tx,v,t) not in PE and (v,t) in RV}; need_tx={tx for tx,v in need}
NONEX=_nonexec_flows(need); del need_tx
_cellkey=lambda c:(c['wallet'],c['token'],c['venue'])
_ctx=C.defaultdict(list)
for (w,t,v,tx,sh) in drops: _ctx[(w,t,v)].append(tx)
_zc=[c for c in audit['cells'] if c['venue'] not in V4V and c['venue'] in CNTV and c['venue'] not in badpool and not c.get('removedUsd')]
EXPL=[c for c in _zc if c['venue'] in PEV and _ctx[_cellkey(c)] and all((tx,c['venue'],c['token']) not in PE and NONEX.get((tx,c['venue']),False) for tx in _ctx[_cellkey(c)])]
_ex={_cellkey(c) for c in EXPL}
G2E,G2R=G.cells(flagged,[c for c in audit['cells'] if c['venue'] not in V4V and _cellkey(c) not in _ex],CNTV,badpool)   # v4 PM cells validate per pool id
G2R['explainedNonExecutionCells']=[dict(wallet=c['wallet'],token=c['token'],venue=c['venue'],legs=len(_ctx[_cellkey(c)]),removedUsd=0.0,why='every leg is an LP deposit/withdraw or one-sided transfer (venue flow not two-sided); not a counted execution') for c in EXPL]
G2W=[f'G2 {len(EXPL)} flagged cell(s) removed $0: every leg is a non-execution venue flow (LP deposit/withdraw or one-sided transfer), explained not blocked'] if EXPL else []
_inf=[]
for c in audit['cells']:
  if c.get('removedUsd') and c['venue'] in PEV:
    n=sum(1 for tx in _ctx[_cellkey(c)] if (tx,c['venue'],c['token']) not in PE)
    if n: _inf.append(dict(wallet=c['wallet'],token=c['token'],venue=c['venue'],legs=len(_ctx[_cellkey(c)]),legsWithoutCountedExecution=n,removedUsd=c['removedUsd']))
G2R['flaggedWithNonExecutionLegs']=_inf
if _inf: G2W.append(f"G2i {len(_inf)} flagged cell(s) that removed USD include legs with no counted execution (LP/one-sided flows); removed ${sum(x['removedUsd'] for x in _inf):,.2f} - methodology review")
def _why(tx,v,tok):
  if KIND.get(v)=='mm' and (v,tok) not in RV: return 'venue/token not counted in row'
  if v in PEV: return 'venue failed exact validation (nothing removed)' if f'{v}:{tok}' in bad else ('venue/token not counted in row' if (v,tok) not in RV else ('execution valued $0 by the row rule' if (tx,v,tok) in PE else ('venue flow is not two-sided (LP deposit/withdraw or one-sided transfer; not a counted execution)' if NONEX.get((tx,v)) else 'counted venue: no execution value in tx (unexplained)')))
  if v in V4V: return 'v4/infinity: no counted, validated pool swap for this token in tx'
  if v in bad: return 'venue failed exact validation (nothing removed)'
  if (v,tok) not in RV: return 'venue/token not counted in row'
  if (tx,v) in PU: return 'execution valued $0 by the row rule'
  return 'counted venue: no execution value in tx (unexplained)'
G3R=G.zero_usd(drops,usd_any,_why)
# per-pool removal (v4 PoolManager split to pool ids by each tx's own swaps)
REM=C.Counter()
for (v,tok),u in rem.items():
  if v not in V4V: REM[(v,tok)]+=u
for (w,t,v,tx,sh) in drops:
  if v in V4V and (w,t,v) in flagged:
    for pid,tk,u,ven in V4S.get(tx,[]):
      if ven==v and t in tk and pid not in bad and (pid,t) in RV: REM[(pid,t)]+=u*sh
assert abs(sum(REM.values())-sum(rem.values()))<0.01,(sum(REM.values()),sum(rem.values()))
LANE={'equity':'publicEquity24hUsd','etf':'etfIndex24hUsd','private':'private24hUsd'}
new=copy.deepcopy(row); TOUCH=set()
for (v,tok),u in REM.items():
  if u<=0: continue
  hit=[(x,p) for x in new['assets'] for p in x['pools'] if p['pairAddress'].lower()==v and x['address'].lower()==tok]
  assert len(hit)==1,(v,tok,len(hit))
  x,p=hit[0]; p['volume24hUsd']=round(p['volume24hUsd']-u,2); p['selfTradeRemovedUsd']=round(p.get('selfTradeRemovedUsd',0)+u,2); TOUCH.add(p['pairAddress'])
  x['volume24hUsd']=round(x['volume24hUsd']-u,2); L=LANE[x['instrumentKind']]; new[L]=round(new[L]-u,2); new['combined24hUsd']=round(new['combined24hUsd']-u,2)
  for i in new.get('issuers') or []:
    if i.get('issuer')==x.get('issuer') and i.get(L) is not None: i[L]=round(i[L]-u,2)
o=new['onchainRecount']; AF=OUT+f'audit-{D}.json'
o['selfTradeRule']=dict(rule=ST.RULE_TEXT,params=ST.PARAMS_A,removedUsd=audit['removedUsdTotal'],removedPoolUsd=audit['removedByKind']['pool'],removedMmUsd=audit['removedByKind']['mm'],
  walletsFlagged=len(audit['wallets']),cellsFlagged=len(flagged),auditFile=AF,baseRow=audit['baseRow'],note='adopted 2026-11-10; cross-asset pool fix adopted 2026-12-03 09:29 MT; staged, not landed.')
new['method']=new['method'].rstrip()+'; 2026-11-10 '+ST.RULE_TEXT
new['generatedAt']=datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z')
raw=json.dumps(new,indent=1); ct=lambda v:round((v or 0)*100); err=[]
if list(new.keys())!=list(row.keys()): err.append('top-level keys changed')
if sum(ct(new[k]) for k in LANE.values())!=ct(new['combined24hUsd']): err.append('lanes != combined')
if abs(sum(ct(a['volume24hUsd']) for a in new['assets'])-ct(new['combined24hUsd']))>len(new['assets']): err.append('assets != combined')
for a in new['assets']:
  if a['pools'] and abs(ct(a['volume24hUsd'])-sum(ct(p['volume24hUsd']) for p in a['pools']))>len(a['pools']): err.append('pools != asset '+a['symbol'])
  for p in a['pools']:
    if (p['volume24hUsd'] or 0)<-0.005: err.append('negative pool '+p['pairAddress'])
    if p['pairAddress'] in TOUCH and p.get('liquidityUsd') and (p['volume24hUsd'] or 0)>50*p['liquidityUsd']: err.append('wash pool counted '+p['pairAddress'])
if re.search(r'helius|dexscreener\.com|geckoterminal',json.dumps(o['selfTradeRule']),re.I): err.append('third-party source referenced')
if bad: err.append(f'{len(bad)} flagged venues fail exact per-execution validation (not removed)')
if abs(row['combined24hUsd']-new['combined24hUsd']-audit['removedUsdTotal'])>0.01*max(1,len(REM)): err.append('combined delta != removed')
G4W,G4R=G.drift('robinhood',row); GW=G4W+G2W+([f"G3 {G3R['byReason']['counted venue: no execution value in tx (unexplained)']} unexplained zero-USD drops"] if G3R['byReason'].get('counted venue: no execution value in tx (unexplained)') else [])
audit['infinityValuation']=INFVAL
audit['ruleAGuard']=G.finalize('robinhood',GERR+G2E,GW,dict(coverage=GCOV,cells=G2R,zeroUsd=G3R,drift=G4R)); err+=GERR+G2E
print('guard',audit['ruleAGuard']['status'],'blocking',GERR+G2E,'warnings',GW,flush=True)
json.dump(audit,open(AF,'w'),indent=1)
T=OUT+f'{D}.json'; open(T,'w').write(raw); h=hashlib.sha256(raw.encode()).hexdigest()
if not err: open(OUT+f'{D}.ok','w').write(f'{h} {new["combined24hUsd"]} validators=pass')
print(json.dumps(dict(errors=err,base=row['combined24hUsd'],new=new['combined24hUsd'],removed=audit['removedUsdTotal'],pool=audit['removedByKind']['pool'],mm=audit['removedByKind']['mm'],dropsWithoutUsd=audit['dropsWithoutCountedUsd'],
  wallets=len(audit['wallets']),top=audit['wallets'][:8],sha256=h,mem=mem())))
