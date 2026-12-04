# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
# Base Nov 9 (or DAY): MM fills + self-trade rule A, exact per-swap USD. Staging only.
import json,gzip,sys,os,collections as C,hashlib,copy,datetime,re,resource
sys.path.insert(0,WS+'/selftrade'); sys.path.insert(0,WS+'/selftrade/adapters')
import selftrade as ST; from evmcommon import *
sys.path.insert(0,WS+'/selftrade/guard'); import ruleA_guard as G   # rule-A hardening 2026-11-11 (no change to the rule or removed USD)
D=sys.argv[1] if len(sys.argv)>1 else '2026-11-09'
R=os.environ.get('BASE_R',WS+'/base-recount'); BT=R+'/fix/blocktime-1109'; SR=os.environ.get('BASE_SR',f'{BT}/sr/{D}-bt1'); O=os.environ.get('BASE_O',f'{BT}/out/{D}-bt1')   # nightly: point BASE_SR/BASE_O at that night's shadow-root/out dirs
MM=os.environ.get('MM_DIR',WS+'/backfill-final/mm-pass/base/'); OUT=os.environ.get('OUT',WS+'/backfill-final/selftrade-A/base/')
sys.path.insert(0,BT); from blocktime import bts
mem=lambda:resource.getrusage(resource.RUSAGE_SELF).ru_maxrss//1024
SRC=os.environ.get('SRC',MM+f'{D}.json')  # Nov 9: landed 320a8f0 row + MM add-on (sha in its .ok)
raw0=open(SRC).read(); row=json.loads(raw0)
TOKS={a['address'].lower() for a in row['assets']}
TR=json.load(open(R+f'/tr-{D}.json.gz','rb')) if False else None
rng=None
with gzip.open(R+f'/tr-{D}.json.gz','rt') as g: head=g.read(200)
S,E,A,B=json.loads(head.split(', "logs"')[0]+'}')['range']
# venues
cand=json.load(gzip.open(MM+f'cand-{D}.json.gz','rt'))['pool42']
VEN=set(cand); KIND={}
for a in row['assets']:
  for p in a['pools']:
    pa=p['pairAddress'].lower()
    if len(pa)==42: VEN.add(pa)
    if p.get('source')=='onchain-mm-pass': KIND[pa]='mm'
for p in row['onchainRecount'].get('propAmmVenues') or []: VEN.add(p['venue'].lower())
ad=json.load(open(MM+f'addon-{D}.json'))
for v in ad['venues']: VEN.add(v['venue']); KIND[v['venue']]='mm'
VEN.add('0x498581ff718922c3f8e6a244956af099b2652b2b')
# executions: (tx, venue) with a pool Swap event (logs file; v4/Infinity singletons via sing file) or a counted MM fill
SWT={'0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822','0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b','0x121cb44ee54098b1a04743c487e7460d8dd429b27f88b1f4d4767396e1a59f79','0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'}
SINGT={'0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f','0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237','0x3e8aae37f890eb1f9d63dd4d2062f3f0be757848a0f0760e4f3e53dad556e861'}
EXE=set(); SPM=C.defaultdict(set)   # SPM: singleton pool id -> manager(s) that emitted its Swap (guard G1 only)
for l in stream_logs(R+f'/logs-{D}.json.gz'):
  if l['t'][0] in SWT: EXE.add((l['tx'],l['a']))
for l in stream_logs(R+f'/sing-{D}.json.gz','item'):
  if l['t'][0] in SINGT: EXE.add((l['tx'],l['a'].lower())); SPM[l['t'][1].lower()].add(l['a'].lower())
for l in stream_logs(MM+f'mmfills-{D}.json.gz','item'): EXE.add((l['tx'],l['venue']))
PA=json.load(open(O+f'/propamm-{D}.json'))
for k in list(PA['pools'])+list(PA.get('venues') or []): EXE.add(('*',k.lower()))
VM=json.load(open(O+f'/vol-merged-{D}.json'))
for k,p in VM['pools'].items():
  if 'transfer flow' in (p.get('pricing') or '') or p.get('dex')=='custom': EXE.add(('*',k.lower()))
print('executions',len(EXE),flush=True)
# ---- guard G1: every counted row pool must be visible to rule A (venue in VEN with >= 1 execution) ----
EXV={v for (tx,v) in EXE}; GENT=[]
for x in row['assets']:
  for p in x['pools']:
    pa=p['pairAddress'].lower(); e=dict(pool=pa,token=x['address'].lower(),usd=p.get('volume24hUsd') or 0,dex=p['dexId'])
    if len(pa)==42: e.update(venue=pa,inVen=pa in VEN,hasExec=pa in EXV)
    elif len(pa)==66:
      m=SPM.get(pa,set()); e.update(venue=','.join(sorted(m)) or None,inVen=bool(m) and all(v in VEN for v in m),hasExec=bool(m) and all(v in EXV for v in m))
    GENT.append(e)
GERR,GCOV=G.coverage('base',GENT); del GENT,SPM
print('guard G1',json.dumps({k:v for k,v in GCOV.items() if k!='uncoveredList'}),flush=True)
if os.environ.get('STAGE')=='coverage': print(json.dumps(GCOV['uncoveredList'][:40],indent=1)); sys.exit(0 if not GERR else 4)
LG=ST.Legs(VEN,KIND,EXE)
net,blk=net_groups(tr_logs(R+f'/tr-{D}.json.gz',TOKS))
for (tx,tok),c in net.items(): LG.from_net(tx,tok,bts(blk[tx]),dict(c))
del net
flagged,drops=ST.evaluate(LG)
print('legs',len(LG.L),'flagged cells',len(flagged),'drops',len(drops),'mem',mem(),flush=True)
FP={v for (w,t,v) in flagged if KIND.get(v,'pool')=='pool'}
# ---- exact per-swap USD for flagged pools (mirror of fix/recount_oc_v2.py, BT_FIX=1, STABLEPX=bt1 stablepx) ----
CP=json.load(open(SR+'/cp_class.json')); DEC=json.load(open(SR+'/dec.json')); PX=json.load(open(SR+f'/px-{D}.json')); STPX=json.load(open(O+f'/stablepx-{D}.json'))['px']
WETH='0x4200000000000000000000000000000000000006'; NATIVE='0x'+'0'*40
STABLE={'0x833589fcd6edb6e08f4c7c32d4f71b54bda02913','0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca','0x50c5725949a6f0c72e6c4a641f24049a917db0cb','0xfde4c96c8593536e31f229ea8f37b2ada2699bb2','0x820c137fa70c8691f0e44dc420a5e53c168921dc','0xb79dd08ea68a908a97220c76d19a6aa9cbde4376'}
VOLQ={WETH:WETH,NATIVE:WETH,'0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee':WETH,'0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf':'0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf','0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42':'0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42'}
V2='0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822'; SOLID='0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b'
V3S={'0x121cb44ee54098b1a04743c487e7460d8dd429b27f88b1f4d4767396e1a59f79','0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67','0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'}
H=lambda b,n: min(n-1,max(0,(bts(b)-S)//3600))
def spx(t,b): h=STPX[t]; return h[H(b,len(h))]
def qpx(t,b): return PX['px'][VOLQ[t]][H(b,PX.get('hours',24))]
PU=C.defaultdict(float); PN=C.Counter(); UNVAL=C.Counter(); SX=C.defaultdict(float); SXT=C.Counter(); SPV={}; RVU={}
for x in row['assets']:
  for p in x['pools']:
    pa=p['pairAddress'].lower()
    if pa in FP and 'stock side x onchain day VWAP' in (p.get('volumeMethod') or '') and pa in CP: SPV[pa]=x['address'].lower(); RVU[pa]=p['volume24hUsd']
for l in stream_logs(R+f'/logs-{D}.json.gz'):
  a=l['a']
  if a not in FP: continue
  t0=l['t'][0]; w=words(l['d'])
  if t0 in (V2,SOLID): i0,i1,o0,o1=(int(x,16) for x in w[:4]); r0,r1=abs(i0-o0),abs(i1-o1)
  elif t0 in V3S: r0,r1=abs(s256(w[0])),abs(s256(w[1]))
  else: continue
  c=CP.get(a); tk=(c[0],c[1]); b=int(l['b']); x0=r0/10**DEC[tk[0]]; x1=r1/10**DEC[tk[1]]
  if tk[0] in STABLE or tk[1] in STABLE: u=x0*spx(tk[0],b) if tk[0] in STABLE else x1*spx(tk[1],b)
  elif tk[0] in VOLQ or tk[1] in VOLQ: u=x0*qpx(tk[0],b) if tk[0] in VOLQ else x1*qpx(tk[1],b)
  elif a in SPV:  # row prices this pool at the stock's onchain day VWAP: usd = VWAP x stock amount -> exact per-swap share of the row value
    st=0 if tk[0]==SPV[a] else 1; SX[(l['tx'],a)]+=(x0,x1)[st]; SXT[a]+=(x0,x1)[st]; PN[a]+=1; continue
  else: UNVAL[a]+=1; continue
  PU[(l['tx'],a)]+=u; PN[a]+=1
for (tx,a),x in SX.items(): PU[(tx,a)]+=RVU[a]*x/SXT[a]
# 2026-11-24 fix (verification only; no rule/param change): flagged prop-AMM pools are priced from
# same-tx Transfers (quote side x hourly Kraken, else stock x day VWAP), not from standard Swap logs,
# so the loop above recomputes $0. Value them from propamm_v2 per-tx executions so validation matches
# the row; usd_of then applies rule A to those venues as usual.
PEX=PA.get('executions') or {}
if not PEX:
  _pe=O+f'/propamm-exec-{D}.json'
  if os.path.exists(_pe):
    _pd=json.load(open(_pe)); PEX=_pd.get('executions') or _pd
PAMO=set(PA.get('pools') or {})
for a in FP:
  if a not in PAMO or a not in PEX or PN[a]: continue
  for e in PEX[a]:
    PU[(e['tx'],a)]+=e['usd']; PN[a]+=1
# validation: per-pool sum vs row
RV={}
for x in row['assets']:
  for p in x['pools']: RV[p['pairAddress'].lower()]=(x['address'].lower(),p['volume24hUsd'])
val={}
for a in FP:
  s=round(sum(u for (tx,p),u in PU.items() if p==a),2); rv=RV.get(a,(None,None))[1]
  val[a]=dict(recomputed=s,row=rv,swaps=PN[a],match=rv is not None and abs(s-rv)<=0.01,unvalued=UNVAL[a])
bad={a:v for a,v in val.items() if not v['match']}
print('pool validation',len(val)-len(bad),'/',len(val),'match; mismatches',bad,flush=True)
# MM fills (exact) per (tx,venue,token): kept fills = those in the add-on
M=json.load(gzip.open(MM+f'mmfills-{D}.json.gz','rt')); MMU=C.defaultdict(float)
cnt={(p['pairAddress'].lower(),x['address'].lower()) for x in row['assets'] for p in x['pools'] if p.get('source')=='onchain-mm-pass'}
drop={v['venue'] for v in ad['venues'] if v['dropped']}
for f in M:
  if (f['venue'],f['tok']) in cnt and f['venue'] not in drop: MMU[(f['tx'],f['venue'],f['tok'])]+=f['usd']
RVT=C.defaultdict(set)   # pool -> tokens the row lists it under (2026-12-03 cross-asset fix)
for x in row['assets']:
  for p in x['pools']: RVT[p['pairAddress'].lower()].add(x['address'].lower())
def usd_of(tx,v,tok):
  if KIND.get(v)=='mm': return MMU.get((tx,v,tok),0.0)
  if v in bad: return 0.0
  if v in RVT and tok not in RVT[v]: return 0.0   # pool counted on another token -> cross_of (removed once from that token's row)
  return PU.get((tx,v),0.0)
def cross_of(tx,v,tok):   # 2026-12-03 cross-asset fix: two-stock pool whose counted volume is booked to the other token
  if KIND.get(v)=='mm' or v in bad or v not in RVT or tok in RVT[v] or len(RVT[v])!=1: return []
  return [(v,next(iter(RVT[v])),PU.get((tx,v),0.0))]
usd_any=lambda tx,v,tok: usd_of(tx,v,tok) or sum(u for _,_,u in cross_of(tx,v,tok))
audit,rem=ST.apply(flagged,drops,usd_of,dict(chain='base',day=D,blocks=[A,B],baseRow=dict(file=SRC,sha256=hashlib.sha256(raw0.encode()).hexdigest(),combined24hUsd=row['combined24hUsd']),kind=KIND,poolValidation=val),cross_of=cross_of)
audit.pop('kind')
# ---- guards G2/G3 (report; G2 blocks) ----
CNTV={p['pairAddress'].lower() for x in row['assets'] for p in x['pools'] if (p.get('volume24hUsd') or 0)>0}
G2E,G2R=G.cells(flagged,audit['cells'],CNTV,bad)
def _why(tx,v,tok):
  if KIND.get(v)=='mm': return 'mm fill not kept/counted for this tx+token'
  if v in bad: return 'venue failed exact validation (nothing removed)'
  if v not in RV: return 'venue not counted in row'
  if (tx,v) in PU: return 'execution valued $0 by the row rule'
  return 'counted venue: no execution value in tx (unexplained)'
G3R=G.zero_usd(drops,usd_any,_why)
# ---- rebuilt row ----
sys.path.insert(0,R); from rowlib import owners,totals,LANE,CNT
new=copy.deepcopy(row); A2={x['address'].lower():x for x in new['assets']}
applied=0.0; TOUCH=set()
for (v,tok),u in rem.items():
  hit=[(x,p) for x in new['assets'] for p in x['pools'] if p['pairAddress'].lower()==v and (KIND.get(v)!='mm' or x['address'].lower()==tok)]   # one MM venue can be listed under several tokens (Base Nov 11: 0x51c7... x10): match on token for MM venues; pools stay strict
  assert len(hit)==1,(v,tok,len(hit))
  x,p=hit[0]; p['volume24hUsd']=round(p['volume24hUsd']-u,2); p['selfTradeRemovedUsd']=round(p.get('selfTradeRemovedUsd',0)+u,2); applied+=u
  # delta update of every aggregate that contains this pool (asset, lane, combined, issuer lane) -- nothing else is recomputed
  x['volume24hUsd']=round(x['volume24hUsd']-u,2); L=LANE[x['instrumentKind']]; new[L]=round(new[L]-u,2); new['combined24hUsd']=round(new['combined24hUsd']-u,2)
  for i in new.get('issuers',[]):
    if i['issuer']==x['issuer'] and i.get(L) is not None: i[L]=round(i[L]-u,2)
  TOUCH.add(p['pairAddress'])
sw=[{'symbol':x['symbol'],'issuer':x['issuer'],'kind':{'private':'preipo'}.get(x['instrumentKind'],x['instrumentKind']),'address':x['address'],'volume24hUsd':round(x['volume24hUsd'],2)} for x in new['assets'] if x['volume24hUsd'] is not None]
sw.sort(key=lambda h:(-h['volume24hUsd'],h['issuer'],h['symbol'].upper())); new['symbolsWithVolume']=sw
o=new['onchainRecount']; AF=OUT+f'audit-{D}.json'
o['selfTradeRule']=dict(rule=ST.RULE_TEXT,params=ST.PARAMS_A,removedUsd=audit['removedUsdTotal'],removedPoolUsd=audit['removedByKind']['pool'],removedMmUsd=audit['removedByKind']['mm'],
  walletsFlagged=len(audit['wallets']),cellsFlagged=len(flagged),auditFile=AF,baseRow=audit['baseRow'],note='adopted 2026-11-10; cross-asset pool fix adopted 2026-12-03 09:29 MT; staged, not landed.')
new['method']=new['method'].rstrip()+'; 2026-11-10 '+ST.RULE_TEXT
new['generatedAt']=datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z')
raw=json.dumps(new,indent=1); ct=lambda v:round((v or 0)*100); err=[]
# validators: stage_bt.py core checks + MM/self-trade consistency
if len(new)!=len(row): err.append(f'keys {len(new)} vs {len(row)}')
if list(new.keys())!=list(row.keys()): err.append('top-level keys changed')
if raw.endswith('\n') or json.dumps(json.loads(raw),indent=1)!=raw: err.append('format')
if new['date']!=D: err.append('date')
if ct(new['publicEquity24hUsd'])+ct(new['private24hUsd'])+ct(new['etfIndex24hUsd'])!=ct(new['combined24hUsd']): err.append('lanes != combined')
if sum(ct(x['volume24hUsd'] or 0) for x in new['assets'])!=ct(new['combined24hUsd']): err.append('assets != combined')
if new['dexscreenerH24Fallbacks']: err.append('dexscreenerH24Fallbacks not empty')
if re.search(r'"(wtSGOV|wtIAU)"',raw): err.append('ST0x non-stock token present')
if re.search(r'helius|dexscreener\.com|geckoterminal\.com',json.dumps(o['selfTradeRule']),re.I) or re.search('helius',raw,re.I): err.append('third-party ref')
if bad: err.append(f'{len(bad)} flagged pools fail exact per-swap validation (not removed)')
if abs(row['combined24hUsd']-new['combined24hUsd']-audit['removedUsdTotal'])>0.01*max(1,len(rem)): err.append('combined delta != removed')
for x in new['assets']:
  for p in x['pools']:
    if (p['volume24hUsd'] or 0)<-0.005: err.append('negative pool '+p['pairAddress'])
    if p['pairAddress'] in TOUCH and p.get('liquidityUsd') and (p['volume24hUsd'] or 0)>50*p['liquidityUsd']: err.append('wash pool counted '+p['pairAddress'])
G4W,G4R=G.drift('base',row); GW=G4W+([f"G3 {G3R['byReason']['counted venue: no execution value in tx (unexplained)']} unexplained zero-USD drops"] if G3R['byReason'].get('counted venue: no execution value in tx (unexplained)') else [])
audit['ruleAGuard']=G.finalize('base',GERR+G2E,GW,dict(coverage=GCOV,cells=G2R,zeroUsd=G3R,drift=G4R)); err+=GERR+G2E
print('guard',audit['ruleAGuard']['status'],'blocking',GERR+G2E,'warnings',GW,flush=True)
json.dump(audit,open(AF,'w'),indent=1)
T=OUT+f'{D}.json'; open(T,'w').write(raw); h=hashlib.sha256(raw.encode()).hexdigest()
if not err: open(OUT+f'{D}.ok','w').write(f'{h} {new["combined24hUsd"]} validators=pass')
print(json.dumps(dict(errors=err,base=row['combined24hUsd'],new=new['combined24hUsd'],removed=audit['removedUsdTotal'],pool=audit['removedByKind']['pool'],mm=audit['removedByKind']['mm'],
  wallets=len(audit['wallets']),top=audit['wallets'][:10],sha256=h,mem=mem()),indent=1))
