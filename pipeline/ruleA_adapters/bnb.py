# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
# BNB Nov 9 (or DAY): MM fills + self-trade rule A, exact per-execution USD. Staging only; reads BNB Volume files read-only.
import json,gzip,sys,os,collections as C,hashlib,copy,datetime,re,resource,bisect
sys.path.insert(0,WS+'/selftrade'); sys.path.insert(0,WS+'/selftrade/adapters')
import selftrade as ST; from evmcommon import *
D=sys.argv[1] if len(sys.argv)>1 else '2026-11-09'
N=WS+'/bnb-volume/recount/nq/'; W=N+D+'/'; MMD=os.environ.get('MM_DIR',WS+'/backfill-final/mm-pass/bnb/'); OUT=os.environ.get('OUT',WS+'/backfill-final/selftrade-A/bnb/')
mem=lambda:resource.getrusage(resource.RUSAGE_SELF).ru_maxrss//1024
SRC=os.environ.get('SRC',OUT+f'mm/{D}.json')   # staged nightly (nightly-final sha 8df2341d...) + MM add-on rebuilt by bnb_mm.py (copy of mm-pass s2_build.py)
raw0=open(SRC).read(); row=json.loads(raw0)
TOKS={a['address'].lower() for a in row['assets']}
PM='0x28e2ea090877bf75740558f6bfb36a5ffee9e9df'; VAULT='0x238a358808379702088667322f80ac48bad5e6c4'
HOLD={PM:PM,'0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b':VAULT,'0xc697d2898e0d09264376196696c51d7abbbaa4a9':VAULT}   # singleton Swap emitter -> token holder
SWT={'0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822','0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b','0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'}
SWV4='0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'   # PROPOSED: Uniswap v4 Swap topic
SINGT={'0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f','0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237','0x3e8aae37f890eb1f9d63dd4d2062f3f0be757848a0f0760e4f3e53dad556e861'}
# venues = every counted/excluded pool + MM candidates + singletons + metric/venue vaults
VEN=set(json.load(gzip.open(MMD+f'cand-{D}.json.gz','rt'))['pool42'])|{PM,VAULT}; KIND={}; POOLOF={}
for a in row['assets']:
  for p in a['pools']:
    pa=p['pairAddress'].lower()
    if len(pa)==42: VEN.add(pa)
    if p.get('source')=='onchain-mm-pass': KIND[pa]='mm'
for e in row.get('excludedPools') or []:
  pa=(e.get('pairAddress') or '').lower()
  if len(pa)==42: VEN.add(pa)
ad=json.load(open(os.path.join(os.path.dirname(SRC),f'addon-{D}.json')))   # addon sits next to the MM row
for v in ad['venues']: VEN.add(v['venue']); KIND[v['venue']]='mm'
VJ=json.load(open(N+f'venues/{D}.json')); MET=json.load(open(N+f'metric/{D}.json'))
VVAULT={}; VCON={}   # venue name -> vault; vault -> row pairAddress (contract)
for k,cfg in (VJ.get('venues') or {}).items():
  if isinstance(cfg,dict) and cfg.get('vault'): VVAULT[k]=cfg['vault'].lower(); VEN.add(cfg['vault'].lower()); VCON[cfg['vault'].lower()]=cfg['contract'].lower()
# executions (tx, venue-address)
EXE=set()
for l in stream_logs(W+f'logs-{D}.json.gz'):
  if l['t'][0] in SWT: EXE.add((l['tx'],l['a'].lower()))
for l in stream_logs(W+f'sing-{D}.json.gz','item'):
  if l['t'][0] in SINGT and l['a'] in HOLD: EXE.add((l['tx'],HOLD[l['a']]))
for e in MET['executions']: EXE.add((e['tx'],e['pool']))
for e in VJ['executions']:
  if e['venue'] in VVAULT: EXE.add((e['tx'],VVAULT[e['venue']]))
for l in stream_logs(MMD+f'mmfills-{D}.json.gz','item'): EXE.add((l['tx'],l['venue']))
CFP=set()   # per-tx transfer-flow pools: every tx is an execution ('*'), EXCEPT pools the row re-counts from Metric Swap events (build5-7):
RPR={p['pairAddress'].lower():(p.get('onchainPricing') or '') for x in row['assets'] for p in x['pools']}   # their counted executions are MET['executions'] only
for p in ijson.items(gzip.open(W+f'cflow-{D}.json.gz','rb'),'pools.item'):
  p=p.lower(); CFP.add(p)
  if not RPR.get(p,'').startswith('Metric Swap event'): EXE.add(('*',p))
print('venues',len(VEN),'executions',len(EXE),'vaults',VVAULT,flush=True)
LG=ST.Legs(VEN,KIND,EXE)
net,blk=net_groups(tr_logs(W+f'tr-{D}.json.gz',TOKS))
TS=json.load(open(N+f'hv6/{D}.ts.json')); TB,TT=TS
def bts(b):
  i=max(0,min(len(TB)-2,bisect.bisect_right(TB,b)-1)); return TT[i]+(TT[i+1]-TT[i])*(b-TB[i])/max(1,TB[i+1]-TB[i])
for (tx,tok),c in net.items(): LG.from_net(tx,tok,bts(blk[tx]),dict(c))
del net; LG.EX=None; del EXE   # memory
flagged,drops=ST.evaluate(LG)
print('legs',len(LG.L),'flagged cells',len(flagged),'drops',len(drops),'mem',mem(),flush=True)
# 2026-11-30 option (a), adopted 2026-11-30: a flagged drop at an MM venue whose fill the MM
# step did not keep because the base row already counts that (tx, stock) as a venue execution (s2_build BASEX dedup, e.g. Elfomo) is removed exactly
# once from the venue-execution row that counts it, never from the MM venue. Strict: the counting venue must be unique and known, and the execution
# must carry counted USD there (usd_of below); otherwise the drop stays 'mm fill not kept' = unexplained and the validator fails.
_r0=json.load(open(WS+'/bnb-volume/out/'+D+'.report.json')); _B0=json.loads(open(WS+'/bnb-volume/out/'+D+'.json').read())
_BV={p['pairAddress'].lower() for a in _B0['assets'] for p in a['pools']}|{(p.get('pairAddress') or '').lower() for p in _B0.get('excludedPools') or []}
XOF=C.defaultdict(set)
if _r0.get('venuesFile'):
  for e in json.load(open(_r0['venuesFile']))['executions']: XOF[(e['tx'],e['stock'].lower())].add(VVAULT.get(e['venue']))
del _B0
RDR=C.Counter(); RDK=set(); RDDUP=0; _nd=[]; _have={(w,t,v,tx) for (w,t,v,tx,sh) in drops}
for d in drops:
  w,tok,v,tx,sh=d
  if KIND.get(v)=='mm' and v not in _BV and (tx,tok) in XOF and len(XOF[(tx,tok)])==1 and None not in XOF[(tx,tok)]:
    vv=next(iter(XOF[(tx,tok)])); RDR[(v,vv,tok)]+=1
    if (w,tok,vv,tx) in _have: RDDUP+=1; continue   # already flagged at the counting venue: removed there once, not twice
    _have.add((w,tok,vv,tx)); RDK.add((w,tok,vv,tx))
    if (w,tok,vv) not in flagged:
      c=dict(flagged[(w,tok,v)]); c.update(venue=vv,venueKind='venue',redirectedFrom=v); flagged[(w,tok,vv)]=c
    d=(w,tok,vv,tx,sh)
  _nd.append(d)
drops=_nd; del _nd,_have
print('option (a) redirect: mm drops -> counting venue execution',sum(RDR.values()),'already flagged there',RDDUP,dict(RDR),flush=True)
RP={}
for a in row['assets']:
  for p in a['pools']: RP.setdefault(p['pairAddress'].lower(),[]).append((a['symbol'],p.get('dexId'),p.get('volume24hUsd'),p.get('onchainPricing')))
FV=C.Counter()
for (w,t,v,tx,sh) in drops: FV[(v,KIND.get(v,'pool'))]+=1
for (v,k),n in FV.most_common(): print(v,k,n,RP.get(v,'')[:2] if v in RP else ('SINGLETON' if v in (PM,VAULT) else 'not-in-row'))
if os.environ.get('STAGE')=='flags': sys.exit()
# ---- exact per-execution USD for flagged venues (mirrors: hv7.py value() for swap-log pools, overlap6.py for Metric pools, s2_build.py for MM fills) ----
FPOOL={v for (w,t,v) in flagged if KIND.get(v,'pool')=='pool' and v not in VCON and v!=PM}   # PROPOSED 2026-12-02: the v4 PoolManager is validated per poolId below, not as one swap-log pool
FVEN={(v,t) for (w,t,v) in flagged if v in VCON}   # venue4/elf6 venues (tessera, elfomo): multi-stock, no Swap log
sys.path.insert(0,N); import k6
F=N+f'fill/{D}/'; H7=json.load(open(N+f'hv7/{D}.json')); PXB=H7['hourBlocks']; HV7=H7['hourVwap']; DAY7=H7['day6']
H6=json.load(open(N+f'hv6/{D}.json')); HV6=H6['hourVwap']; DAY6=H6['day6']; assert H6['hourBlocks']==PXB
CL=k6.Clock(D,PXB); PXF=json.load(open(F+f'px-{D}.json')); assert PXF['blocks']==PXB
CPF=json.load(open(F+'cp_class.json')); DECF=json.load(open(F+'dec.json')); FR=json.load(open(F+'fillrep.json'))['stockDayVwap']
STABLE={'0x55d398326f99059ff775485246999027b3197955','0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d','0xe9e7cea3dedca5984780bafc599bd69add087d56','0xc5f0f7b66764f6ec8c8dff7ba683102295e16409','0x1af3f329e8be154074d8769d1ffa4ee058b1dbc3','0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d'}
WBNB='0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c'; VOLQ={WBNB:WBNB,'0x'+'0'*40:WBNB,'0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee':WBNB,'0x7130d2a12b9bcbfae4f2634d864a1ee1ce3ead9c':'0x7130d2a12b9bcbfae4f2634d864a1ee1ce3ead9c','0x2170ed0880ac9a755fd29b2688956bd959f933f8':'0x2170ed0880ac9a755fd29b2688956bd959f933f8'}
def hr(b): return max(0,min(23,bisect.bisect_right(PXB,b)-1))
def sp(t,b): return k6.hourpx(t,CL.ts(b))
def sU(b): return sp(k6.USDT,b)
def qpx(tok,b):
  t=VOLQ[tok]; bl=PXF['blocks']; p=PXF['px'][t]
  for i in range(len(bl)-1):
    if b<=bl[i+1]: f=(b-bl[i])/max(1,bl[i+1]-bl[i]); return p[i]+(p[i+1]-p[i])*max(0,min(1,f))
  return p[-1]
def SPX(t,b):
  v=HV7.get(t,[None]*24)[hr(b)]; return v if v is not None else DAY7[t]
def HP(t,b):
  v=(HV6.get(t) or [None]*24)[hr(b)]; return DAY6[t] if v is None else v
V2='0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822'; SOLID='0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b'
V3S={'0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'}
PU=C.defaultdict(float); PN=C.Counter(); UNVAL=C.Counter(); HOW={}
METP={e['pool'] for e in MET['executions']}
SWP={p:H7['pools'][p]['cat'] for p in FPOOL if p in H7['pools'] and p not in METP}
for l in stream_logs(F+f'logs-{D}.json.gz'):
  a=l['a'].lower()
  if a not in SWP: continue
  t0=l['t'][0]; w=words(l['d'])
  if t0 in (V2,SOLID): i0,i1,o0,o1=(int(x,16) for x in w[:4]); r0,r1=abs(i0-o0),abs(i1-o1)
  elif t0 in V3S: r0,r1=abs(s256(w[0])),abs(s256(w[1]))
  else: continue
  c=CPF[a]; tk=(c[0],c[1]); b=int(l['b']); x0=r0/10**DECF[tk[0]]; x1=r1/10**DECF[tk[1]]; cat=SWP[a]
  if cat=='stable': i=0 if tk[0] in STABLE else 1; u=(x0,x1)[i]*sp(tk[i],b)
  elif cat=='volq': i=0 if tk[0] in VOLQ else 1; u=(x0,x1)[i]*qpx(tk[i],b)*sU(b)
  else: i=0 if tk[0] in FR else 1; u=(x0,x1)[i]*SPX(tk[i],b)
  PU[(l['tx'],a)]+=u; PN[a]+=1; HOW[a]='hv7 '+cat
for e in MET['executions']:
  p=e['pool']
  if p not in FPOOL: continue
  if e['pricing']=='stable':
    sts=[(t,a) for t,a in ((e['t0'],e['a0']),(e['t1'],e['a1'])) if t in STABLE]; u=max(abs(int(a))/10**DECF.get(t,18)*(sp(t,e['b']) if t in k6.PAIR else 1.0) for t,a in sts)
  elif e['pricing']=='volatile-quote': u=e['usd']*sU(e['b'])
  elif e['pricing']=='stock-vwap' and e['t0'] in FR: u=abs(int(e['a0']))/10**DECF.get(e['t0'],18)*HP(e['t0'],e['b'])
  else: UNVAL[p]+=1; continue
  PU[(e['tx'],p)]+=u; PN[p]+=1; HOW[p]='overlap6 metric'
OVP=json.load(open(N+f'ovl6/{D}.json'))['pools']
# 2026-11-16 fix (verification only; no rule/param change): flagged pools the row prices by per-tx transfer flow (cflow pools, e.g. a pool whose
# pair() lookup failed that day) had no valuation path here -> recomputed $0 -> 'fails exact validation'. Mirror ovl7/overlap7.py exactly:
# per tx, net ERC20 flow of the pool; swap only if it has both an in and an out token; stable side x Kraken hourly (k6), else BNB/BTCB/ETH x
# PancakeSwap v3 px x USDT/USD, else max(stock amount x same-ET-hour VWAP from hv7, fallback DAY7). Overlap class (a) removal below as for all pools.
CFLOWM='per-tx net ERC20 Transfer flow of the pool'
CFV={a for a in FPOOL if a in CFP and a not in SWP and a not in METP and RPR.get(a,'').startswith(CFLOWM)}
if CFV:
  _fl=C.defaultdict(lambda:C.defaultdict(C.Counter)); _cb={}; _seen=set()
  for l in ijson.items(gzip.open(W+f'cflow-{D}.json.gz','rb'),'logs.item'):
    if (l['tx'],l['i']) in _seen or l['t'][0]!=TRANSFER or len(l['t'])<3: continue
    _seen.add((l['tx'],l['i'])); v=int(l['d'],16) if len(l['d'])>2 else 0; f='0x'+l['t'][1][-40:]; t='0x'+l['t'][2][-40:]
    for pp,sg in ((t,1),(f,-1)):
      if pp in CFV: _fl[pp][l['tx']][l['a']]+=sg*v; _cb[l['tx']]=l['b']
  del _seen
  for a in CFV:
    for tx,fl in _fl[a].items():
      fl={t:v for t,v in fl.items() if v}
      if len(fl)<2 or any(DECF.get(t) is None for t in fl): continue
      if not any(v>0 for v in fl.values()) or not any(v<0 for v in fl.values()): continue
      amt={t:abs(v)/10**DECF[t] for t,v in fl.items()}; b=_cb[tx]
      st=[t for t in amt if t in STABLE]; vq=[t for t in amt if t in VOLQ]; pr=[t for t in amt if t in FR]
      if st: u=max(amt[t]*sp(t,b) for t in st)
      elif vq: u=max(amt[t]*qpx(t,b) for t in vq)*sU(b)
      elif pr: u=max(amt[t]*SPX(t,b) for t in pr)
      else: UNVAL[a]+=1; continue
      PU[(tx,a)]+=u; PN[a]+=1; HOW[a]='cflow per-tx flow (overlap7 mirror)'
  del _fl
for p in FPOOL:   # overlap (class a pass-through) removed per tx, exactly as build7 (gross - overlap)
  for r in (OVP.get(p) or {}).get('removed') or []: PU[(r['tx'],p)]-=r['usd']
RV={}
for x in row['assets']:
  for p in x['pools']: RV[p['pairAddress'].lower()]=p['volume24hUsd']
val={}
for a in FPOOL:
  s=round(sum(u for (tx,p),u in PU.items() if p==a),2); rv=RV.get(a)
  val[a]=dict(recomputed=s,row=rv,executions=PN[a],match=rv is not None and abs(s-rv)<=0.01,unvalued=UNVAL[a],how=HOW.get(a))
# PROPOSED 2026-12-02 (mirrors rh.py V4S/PIDU): v4 PoolManager flagged cells are valued per poolId with the row's own stable-side rule
# (H7 pools[pid].cat=='stable': |stable amount| x Kraken hourly). A drop is removed only from a pool the row counts; a pool the row lists in
# excludedPools (wash 50x / zero-liquidity / unpriced) is 'not counted in row' = $0, explained; any other pool must reproduce its row volume to $0.01.
V4S=C.defaultdict(list); V4PU=C.Counter(); V4PN=C.Counter(); V4TK={}; V4TX=C.defaultdict(set)
_ft={t for (w,t,v) in flagged if v==PM}
if _ft:
  _sp=json.load(open(W+'singleton_pools.json'))
  V4TK={pid:(m['c0'],m['c1']) for pid,m in _sp.items() if pid!='_done' and m.get('manager')==PM and (m['c0'] in _ft or m['c1'] in _ft)}; del _sp
  for l in stream_logs(W+f'sing-{D}.json.gz','item'):
    if l['a'].lower()!=PM or l['t'][0]!=SWV4 or l['t'][1] not in V4TK: continue
    pid=l['t'][1]; V4TX[l['tx']].add(pid); c0,c1=V4TK[pid]; cat=(H7['pools'].get(pid) or {}).get('cat'); w=words(l['d']); b=int(l['b'])
    if cat=='stable':
      i=0 if c0 in STABLE else 1; t=(c0,c1)[i]; u=abs(s256(w[i]))/10**DECF[t]*sp(t,b)
    elif cat=='stock':  # 2026-12-02 v4stock1202: stock-priced v4 poolIds valued like hv7 value(); volq stays unvalued/blocking
      i=0 if c0 in FR else 1; t=(c0,c1)[i]; u=abs(s256(w[i]))/10**DECF[t]*SPX(t,b)
    else: UNVAL[pid]+=1; continue   # volq v4 pools: not valued here -> pool fails validation -> stays blocking (never silently $0)
    V4PU[pid]+=u; V4PN[pid]+=1; V4S[l['tx']].append((pid,u))
  _dtx={tx for (w,t,v,tx,sh) in drops if v==PM}; V4T={pid for tx in _dtx for pid in V4TX.get(tx,())}   # validate only pools a flagged drop actually touched
  for pid in V4T:
    _cat=(H7['pools'].get(pid) or {}).get('cat'); _how='v4 per-poolId swap (stock side x same-ET-hour VWAP)' if _cat=='stock' else 'v4 per-poolId swap (stable side x Kraken hourly)'
    rv=RV.get(pid); val[pid]=dict(recomputed=round(V4PU[pid],2),row=rv,executions=V4PN[pid],match=rv is not None and abs(round(V4PU[pid],2)-rv)<=0.01,unvalued=UNVAL[pid],how=_how)
# venue pools (build7.py: row volume per (venue,stock) = sum of overlapFile venueExecutions usd, minus class (a) pass-through overlap)
REP0=json.load(open(WS+'/bnb-volume/out/'+D+'.report.json')); OVF=REP0['overlapFile']
VNAME={v:k for k,v in VVAULT.items()}; PV=C.defaultdict(float); PVN=C.Counter()
if FVEN:
  for x in json.load(open(OVF))['venueExecutions']:
    v=VVAULT.get(x['venue']); o=x['overlap']
    if v is None or (v,x['stock'].lower()) not in FVEN or (o and o['class']=='a'): continue
    PV[(x['tx'],v,x['stock'].lower())]+=x['usd']; PVN[(v,x['stock'].lower())]+=1
RVS={(p['pairAddress'].lower(),x['address'].lower()):p['volume24hUsd'] for x in row['assets'] for p in x['pools']}
for (v,t) in FVEN:
  s=round(sum(u for (tx,vv,tt),u in PV.items() if vv==v and tt==t),2); rv=RVS.get((VCON[v],t))
  val[f'{VCON[v]}:{t}']=dict(recomputed=s,row=rv,executions=PVN[(v,t)],match=rv is not None and abs(s-rv)<=0.01,unvalued=0,how=f'{OVF.split("/nq/")[-1]} venueExecutions ({VNAME[v]})')
# 2026-11-13 code fix: a flagged venue the row does not count (row=None) contributes $0 (INTEGRATION.md: 'A venue that is not counted in the row contributes $0').
# Accepted only if the row itself lists it in excludedPools (wash 50x / $0-liq / unpriced) or it is a singleton whose flagged tokens are all pPOLY/U. Nothing is removed from it.
XT={'0xce24439f2d9c6a2289f741120fe202248b666666','0x1d80392d12caaaf9e333bb0bb7f021eacf297fe6'}
EXCLV={(e.get('pairAddress') or '').lower():(e.get('reason') or '') for e in row.get('excludedPools') or []}
NC={}
for a,v in val.items():
  if v['row'] is not None or ':' in a: continue
  ft={t for (w,t,vv) in flagged if vv==a}
  if a in EXCLV: NC[a]='excluded in row: '+EXCLV[a]
  elif a in (PM,VAULT) and ft and ft<=XT: NC[a]='singleton, flagged tokens are pPOLY/U only (excluded)'
  if a in NC: v['notCountedInRow']=NC[a]; v['match']=True
bad={a:v for a,v in val.items() if not v['match']}
print('pool validation',len(val)-len(bad),'/',len(val),'match; mismatches',bad,flush=True)
# MM fills: the kept set of bnb_mm.py (s2_build): not a base-row venue, (tx,stock) not a base-row venue execution, no pPOLY/U, venue not dropped
rep0=json.load(open(WS+'/bnb-volume/out/'+D+'.report.json')); BASE=json.loads(open(WS+'/bnb-volume/out/'+D+'.json').read())
BASEV={p['pairAddress'].lower() for a in BASE['assets'] for p in a['pools']}|{(p.get('pairAddress') or '').lower() for p in BASE.get('excludedPools') or []}
BASEX={(e['tx'],e['stock'].lower()) for e in json.load(open(rep0['venuesFile']))['executions']} if rep0.get('venuesFile') else set()
XT={'0xce24439f2d9c6a2289f741120fe202248b666666','0x1d80392d12caaaf9e333bb0bb7f021eacf297fe6'}; DROPV={v['venue'] for v in ad['venues'] if v['dropped']}
MMU=C.defaultdict(float); MMS=C.defaultdict(float)
for f in stream_logs(MMD+f'mmfills-{D}.json.gz','item'):
  if f['venue'] in BASEV or (f['tx'],f['tok']) in BASEX or f['tok'] in XT or set(f['opp'])&XT or f['venue'] in DROPV: continue
  MMU[(f['tx'],f['venue'],f['tok'])]+=f['usd']; MMS[(f['venue'],f['tok'])]+=f['usd']
mmrow={(p['pairAddress'].lower(),x['address'].lower()):p['volume24hUsd'] for x in row['assets'] for p in x['pools'] if p.get('source')=='onchain-mm-pass'}
mmbad=[k for k in set(mmrow)|set(MMS) if abs(round(MMS.get(k,0),2)-(mmrow.get(k) or 0))>0.01]
print('mm fill validation',len(mmrow)-len(mmbad),'/',len(mmrow),'bad',mmbad[:5],flush=True)
RVT=C.defaultdict(set)   # pool -> tokens the row lists it under (2026-12-03 cross-asset fix)
for (pa,t) in RVS: RVT[pa].add(t)
def usd_of(tx,v,tok):
  if KIND.get(v)=='mm': return MMU.get((tx,v,tok),0.0)
  if v==PM: return sum(u for pid,u in V4S.get(tx,[]) if pid not in bad and pid not in NC and (pid,tok) in RVS and tok in V4TK[pid])   # PROPOSED: only pools the row counts
  if v in NC: return 0.0
  if v in VCON: return 0.0 if f'{VCON[v]}:{tok}' in bad else PV.get((tx,v,tok),0.0)
  if v in bad: return 0.0
  if v in RVT and tok not in RVT[v]: return 0.0   # pool counted on another token -> cross_of (removed once from that token's row)
  return PU.get((tx,v),0.0)
def cross_of(tx,v,tok):   # 2026-12-03 cross-asset fix: two-stock pool whose counted volume is booked to the other token
  if KIND.get(v)=='mm' or v in NC: return []
  if v==PM:   # v4 singleton pools: per pool id, the flagged token's side not counted, the other token's side counted -> book on that (pid, other)
    out=[]
    for pid,u in V4S.get(tx,[]):
      tk=V4TK.get(pid,())
      if pid in bad or pid in NC or tok not in tk or (pid,tok) in RVS: continue
      y=tk[0] if tk[1]==tok else tk[1]
      if (pid,y) in RVS: out.append((pid,y,u))
    return out
  if v in VCON:
    c=VCON[v]
    if (c,tok) in RVS: return []
    return [(v,y,PV.get((tx,v,y),0.0)) for y in sorted(RVT.get(c,())) if y!=tok and f'{c}:{y}' not in bad]
  if v in bad or v not in RVT or tok in RVT[v] or len(RVT[v])!=1: return []
  return [(v,next(iter(RVT[v])),PU.get((tx,v),0.0))]
usd_any=lambda tx,v,tok: usd_of(tx,v,tok) or sum(u for _,_,u in cross_of(tx,v,tok))
audit,rem=ST.apply(flagged,drops,usd_of,dict(chain='bnb',day=D,blocks=PXB[::24] if len(PXB)>1 else PXB,baseRow=dict(file=SRC,sha256=hashlib.sha256(raw0.encode()).hexdigest(),combined24hUsd=row['combined24hUsd']),kind=KIND,poolValidation=val,mmFillValidation=dict(venues=len(mmrow),mismatches=mmbad)),cross_of=cross_of)
audit.pop('kind')
# PROPOSED: ST.apply books v4 removals under the manager venue; the row removal below needs the poolId. Re-key (PM,tok) -> (pid,tok) with the same USD.
_pmrem={k:u for k,u in rem.items() if k[0]==PM}
if _pmrem:
  _rp=C.defaultdict(float); _rn=C.Counter(); _sn0=set()
  for (w,tok,v,tx,sh) in drops:
    if v!=PM or (w,tok,v,tx) in _sn0: continue
    _sn0.add((w,tok,v,tx))
    for pid,u in V4S.get(tx,[]):
      if pid not in bad and pid not in NC and (pid,tok) in RVS and tok in V4TK[pid]: _rp[(pid,tok)]+=u*min(1.0,sh); _rn[(pid,tok)]+=1
  assert abs(sum(_rp.values())-sum(_pmrem.values()))<0.01*max(1,len(_rp)),('v4 per-pool split != manager total',sum(_rp.values()),sum(_pmrem.values()))
  for k in _pmrem: del rem[k]
  for k,u in _rp.items(): rem[k]=u
  audit['removedByVenueToken']=[x for x in audit['removedByVenueToken'] if x['venue']!=PM]+[dict(venue=pid,token=tok,usd=round(u,2),txs=_rn[(pid,tok)]) for (pid,tok),u in _rp.items() if round(u,2)]
  audit['removedByVenueToken'].sort(key=lambda x:-x['usd'])
_ru=C.defaultdict(float); _rn=C.Counter()
for (w,tok,vv,tx,sh) in drops:
  if (w,tok,vv,tx) in RDK:
    u=usd_of(tx,vv,tok)
    if u: _ru[(vv,tok)]+=u*min(1.0,sh); _rn[(vv,tok)]+=1
audit['optionA']=dict(note='flagged MM-venue drops whose (tx, stock) the base row counts as a venue execution are removed once from that venue row (adopted 2026-11-30)',
  redirected=[dict(fromMmVenue=v,toVault=vv,venue=VNAME.get(vv),rowContract=VCON.get(vv),token=t,drops=n,removedUsd=round(_ru[(vv,t)],2)) for (v,vv,t),n in sorted(RDR.items())],
  alreadyFlaggedAtVenue=RDDUP,redirectedRemovedUsd=round(sum(_ru.values()),2))
_bv=C.defaultdict(float)
for (v,t),u in rem.items(): _bv[VCON.get(v,v)]+=u
audit['removedByVenue']=[dict(venue=k,name=VNAME.get(next((x for x,c in VCON.items() if c==k),None)),kind=KIND.get(k,'pool'),usd=round(u,2)) for k,u in sorted(_bv.items(),key=lambda x:-x[1]) if round(u,2)]
ZD=C.Counter(); _sn=set()   # diagnostic only: drops with no counted USD, by (venue, token, reason)
for (w,tok,v,tx,sh) in drops:
  if (w,tok,v,tx) in _sn: continue
  _sn.add((w,tok,v,tx))
  if not usd_any(tx,v,tok):
    if KIND.get(v)=='mm': r='mm venue dropped by rule: '+str(next((x['dropped'] for x in ad['venues'] if x['venue']==v),'')) if v in DROPV else ('mm fill pPOLY/U (excluded)' if tok in XT else 'mm fill not kept')
    elif v in NC: r='venue not counted in row: '+NC[v]
    elif v==PM:
      if V4S.get(tx) and all(pid in NC for pid,u in V4S[tx] if tok in V4TK[pid]):
        r='venue not counted in row: '+'; '.join(sorted({NC[pid] for pid,u in V4S.get(tx,[]) if pid in NC}))
      elif any(pid in bad for pid,u in V4S.get(tx,[])):
        r='venue failed validation'
      elif any(pid not in bad and pid not in NC and tok in V4TK.get(pid,()) and (pid, V4TK[pid][0] if V4TK[pid][1]==tok else V4TK[pid][1]) in RVS for pid,u in V4S.get(tx,[])):
        r='stock-stock v4 volume counted on the other token'  # 2026-12-02 ss-expl: explanation only; usd_of / rem unchanged
      else:
        r='tx: venue flow but no counted execution value'
    else: r='venue failed validation' if (f'{VCON[v]}:{tok}' if v in VCON else v) in bad else 'tx: venue flow but no counted execution value'
    ZD[(v,tok,r)]+=1
print('zero-usd drops',sum(ZD.values()),[(k,n) for k,n in ZD.most_common()],flush=True)
EXPL=lambda r:r.startswith('mm venue dropped by rule') or r.startswith('venue not counted in row') or r=='mm fill pPOLY/U (excluded)' or r=='stock-stock v4 volume counted on the other token'
audit['zeroUsdByReason']={f'{v}|{t}|{r}':n for (v,t,r),n in ZD.items()}; audit['zeroUsdUnexplained']=sum(n for (v,t,r),n in ZD.items() if not EXPL(r))
# ---- rebuilt row: delta update of each aggregate containing a touched pool ----
LANE={'equity':'publicEquity24hUsd','etf':'etfIndex24hUsd','private':'private24hUsd'}
new=copy.deepcopy(row); TOUCH=set()
rem={k:round(u,2) for k,u in rem.items() if round(u,2)}
audit['removedUsdTotal']=round(sum(rem.values()),2)
audit['removedByKind']={k:round(sum(u for (v,t),u in rem.items() if KIND.get(v,'pool')==k),2) for k in ('pool','mm')}
for (v,tok),u in rem.items():
  v=VCON.get(v,v)
  hit=[(x,p) for x in new['assets'] for p in x['pools'] if p['pairAddress'].lower()==v and x['address'].lower()==tok]
  if not hit: hit=[(x,p) for x in new['assets'] for p in x['pools'] if p['pairAddress'].lower()==v]
  assert len(hit)==1,(v,tok,len(hit))
  x,p=hit[0]; p['volume24hUsd']=round(p['volume24hUsd']-u,2); p['selfTradeRemovedUsd']=round(p.get('selfTradeRemovedUsd',0)+u,2); TOUCH.add(p['pairAddress'])
  x['volume24hUsd']=round(x['volume24hUsd']-u,2); L=LANE[x['instrumentKind']]; new[L]=round(new[L]-u,2); new['combined24hUsd']=round(new['combined24hUsd']-u,2)
  cell=new['issuersByLane'][x['instrumentKind']].get((x.get('issuer') or '').lower())
  if cell and cell.get('usd') is not None: cell['usd']=round(cell['usd']-u,2)
new['withVolumeEquityCount']=sum(1 for a in new['assets'] if a['instrumentKind']=='equity' and a['volume24hUsd'])
o=new['onchainRecount']; AF=OUT+f'audit-{D}.json'
o['selfTradeRule']=dict(rule=ST.RULE_TEXT,params=ST.PARAMS_A,removedUsd=audit['removedUsdTotal'],removedPoolUsd=audit['removedByKind']['pool'],removedMmUsd=audit['removedByKind']['mm'],
  walletsFlagged=len(audit['wallets']),cellsFlagged=len(flagged),auditFile=AF,baseRow=audit['baseRow'],note='adopted 2026-11-10; cross-asset pool fix adopted 2026-12-03 09:29 MT; staged, not landed.')
new['method']=new['method'].rstrip()+'; 2026-11-10 '+ST.RULE_TEXT
new['generatedAt']=datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z')
raw=json.dumps(new,indent=1); ct=lambda v:round((v or 0)*100); err=[]
# validators: s2_build.py checks (same set) + self-trade consistency
if list(new.keys())!=list(row.keys()): err.append('top-level keys changed')
if sum(ct(new[k]) for k in LANE.values())!=ct(new['combined24hUsd']): err.append('lanes != combined')
if abs(sum(ct(a['volume24hUsd']) for a in new['assets'])-ct(new['combined24hUsd']))>len(new['assets']): err.append('assets != combined')
for a in new['assets']:
  if a['pools'] and abs(ct(a['volume24hUsd'])-sum(ct(p['volume24hUsd']) for p in a['pools']))>1: err.append('pools != asset '+a['symbol'])
  for p in a['pools']:
    if (p['volume24hUsd'] or 0)<-0.005: err.append('negative pool '+p['pairAddress'])
    if p.get('liquidityUsd') is not None and round(p['liquidityUsd'],2)<=0: err.append('zero-liq pool counted '+p['pairAddress'])
    if p.get('liquidityUsd') and (p['volume24hUsd'] or 0)>50*p['liquidityUsd']: err.append('wash pool counted '+p['pairAddress'])
  if a['pools'] and a['symbol'].lower() in ('ppoly','u'): err.append('pPOLY/U asset counted')
for ln,iss in new['issuersByLane'].items():
  for name,cell in iss.items():
    m=[a for a in new['assets'] if a['instrumentKind']==ln and (a.get('issuer') or '').lower()==name]
    if cell['pools'] and abs(ct(cell['usd'])-sum(ct(a['volume24hUsd']) for a in m))>len(m): err.append(f'issuer cell {ln}/{name} != assets')
if new['dexscreenerH24Fallbacks']: err.append('dexscreenerH24Fallbacks not empty')
if re.search(r'helius|dexscreener\.com|geckoterminal',json.dumps(o['selfTradeRule']),re.I): err.append('third-party source referenced')
if bad: err.append(f'{len(bad)} flagged pools fail exact per-execution validation (not removed)')
if mmbad: err.append('mm fills do not reproduce row')
if abs(row['combined24hUsd']-new['combined24hUsd']-audit['removedUsdTotal'])>0.01*max(1,len(rem)): err.append('combined delta != removed')
if audit['zeroUsdUnexplained']: err.append(f"{audit['zeroUsdUnexplained']} drops without counted USD (unexplained; {audit['dropsWithoutCountedUsd']} total)")
json.dump(audit,open(AF,'w'),indent=1)
T=OUT+f'{D}.json'; open(T,'w').write(raw); h=hashlib.sha256(raw.encode()).hexdigest()
if not err: open(OUT+f'{D}.ok','w').write(f'{h} {new["combined24hUsd"]} validators=pass')
print(json.dumps(dict(errors=err,base=row['combined24hUsd'],new=new['combined24hUsd'],removed=audit['removedUsdTotal'],pool=audit['removedByKind']['pool'],mm=audit['removedByKind']['mm'],
  wallets=len(audit['wallets']),top=audit['wallets'][:8],sha256=h,mem=mem())))
