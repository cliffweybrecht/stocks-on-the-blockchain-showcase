# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
# Solana DAY: self-trade rule A (same module/params as EVM) on the v2 nightly row, exact per-execution USD mirrored from build.py. Staging only.
# Inputs (read-only): onchain/raw/DAY/*.jsonl.gz (main, off-curve owners), onchain/raw/DAY/selftrade/*.jsonl.gz (sidecar from fetch.py SELFTRADE_KEEP=1:
# on-curve owners), work/DAY.agg.pkl + work/DAY.pools.json (final v1 build), v2/work/jz_DAY.json, v2/work/DAY.scorchml.json, v2/DAY.report.json, row SRC.
# Writes only OUT (default $PIPELINE_ROOT/backfill-final/selftrade-A/solana/): DAY.json, audit-DAY.json, DAY.ok (validators pass).
# Env: SRC (row; default nightly-final/solana/DAY.json), OUT, RAW (raw day dir), SAMPLE_MINTS (comma list: read only those addresses' files -> dry run,
# never writes a row), MAXMB (abort above this RSS, default 1400).
import json,gzip,sys,os,glob,pickle,collections as C,hashlib,copy,datetime,re,resource,orjson
sys.path.insert(0,WS+'/selftrade'); sys.path.insert(0,WS+'/sol-recount/onchain')
import selftrade as ST; import build as B
D=sys.argv[1]; R=WS+'/sol-recount/onchain'
SRC=os.environ.get('SRC',f'{WS}/nightly-final/solana/{D}.json'); OUT=os.environ.get('OUT',WS+'/backfill-final/selftrade-A/solana/')
RAW=os.environ.get('RAW',f'{R}/raw/{D}'); SAMPLE=[x for x in os.environ.get('SAMPLE_MINTS','').split(',') if x]; MAXMB=int(os.environ.get('MAXMB','1400'))
mem=lambda:resource.getrusage(resource.RUSAGE_SELF).ru_maxrss//1024
def guard(where):
  if mem()>MAXMB: sys.exit(f'ABORT memory {mem()} MB > {MAXMB} at {where} (no row written)')
raw0=open(SRC).read(); row=json.loads(raw0); REP=json.load(open(f'{R}/v2/{D}.report.json'))
W=json.load(open(f'{R}/work/{D}.pools.json'))
NT,_nm,_pools,AGG,_lastp,ALLV,_progc=pickle.load(open(f'{R}/work/{D}.agg.pkl','rb')); del _pools,_lastp,_progc
JZ=json.load(open(f'{R}/v2/work/jz_{D}.json')); SM=json.load(open(f'{R}/v2/work/{D}.scorchml.json'))
MO='EHcege7dok1iYs7SxL2XzDPvhg6XzMVcx2V5SkMUurJP'; WSOL=B.WSOL; REG=B.REG; STABLE=B.STABLE
mint_of=lambda x: WSOL if x.startswith('SOL:') else ALLV.get(x,(None,None))[1]
TOKS={a['address'] for a in row['assets']}
# ---- counted venues: row pools (v1 keys by pool_addr, minus duplicate-pairing keys) + JupiterZ rows ----
RP={}; JZPA={}
for a in row['assets']:
  for p in a['pools']:
    if p['dexId']=='jupiterz': JZPA[a['address']]=p['pairAddress']
    else: RP[p['pairAddress']]=(a['address'],p['volume24hUsd'])
DUPX={'|'.join(e['vaults']) for e in REP['excludedPools'] if e.get('rule')=='duplicate-pairing' and e.get('vaults')}
CK={vk:v['pairAddress'] for vk,v in W.items() if v['pairAddress'] in RP and vk not in DUPX and v['prog'] in B.DEX and v['prog'] not in B.NOTED}
VA={}   # vault account -> venue id (every pool the build saw; counted ones by pairAddress)
for vk,v in W.items():
  vid=v['pairAddress'] or 'vk:'+vk
  for x in vk.split('|'):
    if not x.startswith('SOL:') and (x not in VA or vk in CK): VA[x]=vid
JZMK={o for r in JZ['rows'].values() for o in r['makers'] if o not in (None,'null')}
VEN=set(VA.values())|set(JZPA.values())|{MO}; KIND={v:'mm' for v in JZPA.values()}
GEN=C.defaultdict(list); MOK=set()     # generic (da*db<0) keys by vault; MO keys use multiscan's rule
for vk,pa in CK.items():
  k=tuple(vk.split('|'))
  if pa==MO: MOK.add(k); continue
  for x in k: GEN[x].append(k)
# ---- build.py prices (hour VWAP from the same agg, same order) ----
hv=C.defaultdict(lambda:[0.0,0.0]); dv=C.defaultdict(lambda:[0.0,0.0])
for vk,v in W.items():
  pg=v['prog']
  if pg not in B.DEX or (B.DEX[pg] in B.PROP and B.DEX[pg]!='hadron'): continue
  key=tuple(vk.split('|'))
  for st,ot in ((key[0],key[1]),(key[1],key[0])):
    if mint_of(st) in REG and mint_of(ot) in STABLE:
      for h,g in AGG.get(key,{}).items():
        i_st=1 if st==key[0] else 2; i_ot=3-i_st; u=g[i_ot]*B.stablepx(mint_of(ot),h)[0]
        hv[(mint_of(st),h)][0]+=u; hv[(mint_of(st),h)][1]+=g[i_st]; dv[mint_of(st)][0]+=u; dv[mint_of(st)][1]+=g[i_st]
def stockpx(m,h):
  x=hv.get((m,h))
  if x and x[1]>0: return x[0]/x[1]
  x=dv.get(m)
  if x and x[1]>0: return x[0]/x[1]
  return None
KV={}
for vk in CK:
  k=tuple(vk.split('|')); om=W[vk]['own']; qm=W[vk]['q']; own=k[0] if mint_of(k[0])==om else k[1]; q=k[1] if own==k[0] else k[0]
  assert mint_of(own)==om and mint_of(q)==qm,(vk,om,qm)
  KV[k]=(own,q,om,qm)
def exec_usd(k,d,h):   # build.py step 4 for one execution (aggregates are linear in dO/dQ, so per-execution terms sum to the row value)
  own,q,om,qm=KV[k]; dO=abs(d.get(own,0.0)); dQ=abs(d.get(q,0.0))
  if qm in STABLE: return dQ*B.stablepx(qm,h)[0]
  if qm==WSOL: p=B.solpx(h); return dQ*p if p else None
  p=stockpx(om,h); u=dO*p if p else None
  if u is None and qm in REG: p=stockpx(qm,h); u=dQ*p if p else None
  return u
del AGG; guard('setup')
# ---- files ----
def files(sub=''):
  fs=sorted(glob.glob(f'{RAW}/{sub}*.jsonl.gz'))
  if SAMPLE: fs=[f for f in fs if os.path.basename(f).split('.c')[0].split('.jsonl')[0] in SAMPLE]
  return fs
SIDE=files('selftrade/'); MAIN=files()
print('main files',len(MAIN),'sidecar files',len(SIDE),'counted keys',len(CK),'venues',len(VEN),flush=True)
def recs(fs):
  for fn in fs:
    with gzip.open(fn,'rb') as f:
      for line in f: yield orjson.loads(line)
ik=lambda x:int(x['sl'])*100000+int(x['i'] or 0)
def _has(bm,sl,ix): return bool((bm.get(sl,0)>>ix)&1)
def _add(bm,sl,ix):
  v=bm.get(sl,0); b=1<<ix
  if v&b: return False
  bm[sl]=v|b; return True
# ---- pass S1/S2 (sidecar): candidate on-curve (owner,stock) pairs need >= 2N stock-changing txs; their txs are joined exactly ----
N2=int(os.environ.get('CAND_MIN',2*ST.PARAMS_A['N'])); cnt=C.Counter()   # CAND_MIN only for tests; the rule needs >=N buys and >=N sells
for x in recs(SIDE):
  for acct,o,m,pre,post,dec in x['u']:
    if m in TOKS and o not in JZMK: cnt[(o,m)]+=1
CAND={k for k,c in cnt.items() if c>=N2}; del cnt
CTM={}; n_ct=0
for x in recs(SIDE):
  if any((o,m) in CAND for acct,o,m,pre,post,dec in x['u']):
    if _add(CTM,int(x['sl']),int(x.get('i') or 0)): n_ct+=1
print('sidecar candidates',len(CAND),'joined txs',n_ct,'mem',mem(),flush=True); guard('sidecar')
# ---- pass M (main): executions + exact USD + venue/off-curve nets ----
LG=ST.Legs(VEN,KIND,None); PU={}; PN=C.Counter(); SUMS=C.defaultdict(float); STORE={}; seenm={}; n_seen=0
SMU=C.defaultdict(float)
for g in SM['legs']: SMU[(g['sig'],g['stock'])]+=g['usd']
SMS={g['sig'] for g in SM['legs']}
def venue_of(acct,o,m):
  if acct in VA: return VA[acct]
  if o==MO: return MO
  if o in JZMK and m in JZPA: return JZPA[m]
  return None
def feed(k,t,nets,exv):
  for m,net in nets.items():
    n2={a:x for a,x in net.items() if x and (a not in VEN or a in exv)}
    if n2: LG.from_net(k,m,t,n2)
def executions(x,b,d,h):
  """-> [(venue, stock mint, usd or None)] for every counted execution in tx x (build.py / multiscan.py / v2 scorch-leg rules)."""
  out=[]; done=set(); mo=[(acct,d[acct]) for acct,o,m,pre,post,dec,prog in b if o==MO and int(post)!=int(pre)]
  for acct,o,m,pre,post,dec,prog in b:
    for kk in GEN.get(acct,()):
      if kk in done: continue
      done.add(kk)
      if d.get(kk[0],0.0)*d.get(kk[1],0.0)<0: out.append((CK['|'.join(kk)],KV[kk][2],exec_usd(kk,d,h)))
  if len(mo)==2 and mo[0][1]*mo[1][1]<0:
    kk=tuple(sorted((mo[0][0],mo[1][0])))
    if kk in MOK: out.append((MO,KV[kk][2],exec_usd(kk,d,h)))
  if x['s'] in SMS:
    for m in TOKS:
      if (x['s'],m) in SMU: out.append((MO,m,SMU[(x['s'],m)]))
  return out
def deltas(x):
  b=x['b']; d={acct:(int(post)-int(pre))/10**dec for acct,o,m,pre,post,dec,prog in b}
  for o,v in x['l'].items(): d['SOL:'+o]=(v[1]-v[0])/1e9
  return b,d
for x in recs(MAIN):
  sl=int(x['sl']); ix=int(x.get('i') or 0)
  if not _add(seenm,sl,ix): continue
  n_seen+=1; k=sl*100000+ix; t=int(x['t']); h=t-t%3600; b,d=deltas(x)
  ex=executions(x,b,d,h); exv={pa for pa,m,u in ex}
  for pa,m,u in ex: PN[pa]+=1; SUMS[pa]+=u or 0.0
  nets=C.defaultdict(lambda:C.defaultdict(float))
  for acct,o,m,pre,post,dec,prog in b:
    if m in TOKS and int(post)!=int(pre): nets[m][venue_of(acct,o,m) or o]+=d[acct]
  in_ct=_has(CTM,sl,ix)
  if not exv and not in_ct:
    feed(k,t,nets,exv)                                # P2P-only / non-execution tx: counterparties only
  elif in_ct: STORE[k]=(t,tuple((m,tuple(v.items())) for m,v in nets.items()) if nets else (),tuple(exv) if exv else ())
  else: feed(k,t,nets,exv)
  if n_seen%500000==0: print('main',n_seen,'legs',len(LG.L),'store',len(STORE),'mem',mem(),flush=True); guard('main')
del seenm,CTM; print('main done txs',NT,'legs',len(LG.L),'store',len(STORE),'execs',sum(PN.values()),'mem',mem(),flush=True); guard('main-done')
# ---- pass S3 (sidecar): add on-curve owners to the stored txs, then feed ----
for x in recs(SIDE):
  k=ik(x); st=STORE.pop(k,None)
  if st is None: continue
  t,nets_t,exv_t=st
  nets={m:dict(vs) for m,vs in nets_t}; exv=set(exv_t)
  for acct,o,m,pre,post,dec in x['u']:
    if m in TOKS and int(post)!=int(pre):
      a=venue_of(acct,o,m) or o; nets.setdefault(m,{}); nets[m][a]=nets[m].get(a,0.0)+(int(post)-int(pre))/10**dec
  feed(k,t,nets,exv)
for k,(t,nets_t,exv_t) in STORE.items(): feed(k,t,{m:dict(vs) for m,vs in nets_t},set(exv_t))
STORE=None; guard('sidecar-join')
# JupiterZ RFQ fills (v2 rows): taken straight from v2/work/jz_DAY.json (many fill txs are not in the per-mint raw files); taker = wallet, maker row = venue
for f in JZ['fills']:
  m=f['stock']
  if m not in JZPA or (SAMPLE and m not in SAMPLE): continue
  k=int(f['sl'])*100000+int(f['i'] or 0); PU[(k,JZPA[m],m)]=PU.get((k,JZPA[m],m),0.0)+f['usd']; PN[JZPA[m]]+=1; SUMS[JZPA[m]]+=f['usd']
  if not f.get('taker'): continue   # taker-less fill: stays counted toward validation, cannot be attributed or dropped
  sg=1 if (f.get('takerDelta') or {}).get(m,0)>0 else -1
  LG.add(f['taker'],m,JZPA[m],k,int(f['t']),sg,abs(f['stockUnits']),1.0)
if os.environ.get('DEBUG_LEGS'): [print('leg',l) for l in LG.L[:int(os.environ['DEBUG_LEGS'])]]
flagged,drops=ST.evaluate(LG)
print('legs',len(LG.L),'flagged cells',len(flagged),'drops',len(drops),'mem',mem(),flush=True)
# ---- exact validation per flagged venue (and every counted venue in sample mode): per-execution sum == row value to $0.01 ----
FV={v for (w,t_,v) in flagged}
# exact per-drop USD: one more main pass over the dropped txs only (keeps per-execution USD out of memory during the big pass)
DK={k for (w,tok,v,k,sh) in drops}; SG={}; seen=set()
if DK:
  for x in recs(MAIN):
    k=ik(x)
    if k not in DK or k in seen: continue
    seen.add(k); SG[k]=x['s']; t=int(x['t']); b,d=deltas(x)
    for pa,m,u in executions(x,b,d,t-t%3600):
      if u: PU[(k,pa,m)]=PU.get((k,pa,m),0.0)+u
del seen
RV={**{pa:v for pa,(m,v) in RP.items()},**{pa:next(p['volume24hUsd'] for a in row['assets'] if a['address']==m for p in a['pools'] if p['pairAddress']==pa) for m,pa in JZPA.items()}}
chk=FV if not SAMPLE else {pa for pa,(m,v) in RP.items() if m in SAMPLE and pa!=MO}|{pa for m,pa in JZPA.items() if m in SAMPLE}|FV
val={pa:dict(recomputed=round(SUMS.get(pa,0.0),2),row=RV.get(pa),execs=PN[pa],match=RV.get(pa) is not None and abs(round(SUMS.get(pa,0.0),2)-RV[pa])<=0.01) for pa in chk}
bad={pa:v for pa,v in val.items() if not v['match']}
if os.environ.get('DEBUG_LEGS') or SAMPLE: print('val',{k:v for k,v in val.items() if v['execs']} if len(val)<60 else '')
print('venue validation',len(val)-len(bad),'/',len(val),'match',flush=True)
if bad: print(' mismatches (first 10)',dict(list(bad.items())[:10]),flush=True)
TOKOF={pa:m for pa,(m,v) in RP.items()}|{pa:m for m,pa in JZPA.items()}
def usd_of(k,v,tok):
  if v in bad or v not in RV: return 0.0
  return PU.get((k,v,tok),0.0)
def cross_of(k,v,tok):   # 2026-12-03 cross-asset fix: a counted pool booked to another token (two-stock pool) -> remove from that token's row
  y=TOKOF.get(v)
  if y is None or y==tok or v in bad or v not in RV: return []
  return [(v,y,PU.get((k,v,y),0.0))]
audit,rem=ST.apply(flagged,drops,usd_of,dict(chain='solana',day=D,baseRow=dict(file=SRC,sha256=hashlib.sha256(raw0.encode()).hexdigest(),combined24hUsd=row['combined24hUsd']),
  kind=KIND,venueValidation=val,sidecarFiles=len(SIDE),txId='slot*100000+index (Solana slot, index in block); signatures listed in dropTxs'),cross_of=cross_of)
audit.pop('kind')
if SAMPLE:
  print(json.dumps(dict(sample=SAMPLE,flagged=len(flagged),drops=len(drops),removedUsd=audit['removedUsdTotal'],validated=len(val),bad=len(bad),mem=mem()),indent=1)); sys.exit(0)
# ---- rebuilt row: delta update in cents of pool, asset, lane, combined (v2build1 recomputes assets/lanes from pool cents; same invariant kept) ----
LANE={'equity':'publicEquity24hUsd','private':'private24hUsd','etf':'etfIndex24hUsd'}
new=copy.deepcopy(row); TOUCH=set(); rc=0
for (v,tok),u in rem.items():
  c=round(u*100)
  if not c: continue
  hit=[(a,p) for a in new['assets'] for p in a['pools'] if p['pairAddress']==v]; assert len(hit)==1,(v,len(hit)); a,p=hit[0]
  p['volume24hUsd']=round(p['volume24hUsd']-c/100,2)   # row schema unchanged (no new keys); per-pool removal is in the audit
  a['volume24hUsd']=sum(round(x['volume24hUsd']*100) for x in a['pools'])/100; L=LANE[B.A[a['address']]['kind']]
  new[L]=round(new[L]-c/100,2); new['combined24hUsd']=round(new['combined24hUsd']-c/100,2); TOUCH.add(v); rc+=c
for a in new['assets']: a['pools']=sorted(a['pools'],key=lambda x:x['volume24hUsd'])
AF=OUT+f'audit-{D}.json'
audit['selfTradeRule']=dict(rule=ST.RULE_TEXT,params=ST.PARAMS_A,removedUsd=rc/100,removedPoolUsd=audit['removedByKind']['pool'],removedMmUsd=audit['removedByKind']['mm'],
  walletsFlagged=len(audit['wallets']),cellsFlagged=len(flagged),auditFile=AF,baseRow=audit['baseRow'],note='adopted 2026-11-10; cross-asset pool fix adopted 2026-12-03 09:29 MT; staged, not landed.')
new['volumeSource']=row['volumeSource']+'+self-trade-rule-A'
# 2026-11-17: the row also carries selfTradeRule (PARAMS_A + RULE_TEXT) under onchainRecount, as base/rh/bnb rows do. No number change.
new.setdefault('onchainRecount',{})['selfTradeRule']=copy.deepcopy(audit['selfTradeRule'])
new['generatedAt']=datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000Z')
raw=json.dumps(new,indent=1); ct=lambda v:round((v or 0)*100); err=[]
# validators (v2build1/check invariants): keys, format, lanes = combined, assets = Σ pools = combined, no negative pool, touched pools not wash (>50x), delta == removed
if [x for x in new if x!='onchainRecount']!=[x for x in row if x!='onchainRecount'] or any(list(p)!=['pairAddress','dexId','volume24hUsd','liquidityUsd'] for a in new['assets'] for p in a['pools'] if p['pairAddress'] in TOUCH): err.append('schema changed')
if json.dumps(json.loads(raw),indent=1)!=raw: err.append('format')
if new['date']!=D: err.append('date')
if ct(new['publicEquity24hUsd'])+ct(new['private24hUsd'])+ct(new['etfIndex24hUsd'])!=ct(new['combined24hUsd']): err.append('lanes != combined')
if sum(ct(a['volume24hUsd']) for a in new['assets'])!=ct(new['combined24hUsd']): err.append('assets != combined')
for a in new['assets']:
  if sum(ct(p['volume24hUsd']) for p in a['pools'])!=ct(a['volume24hUsd']): err.append('asset != pools '+a['symbol'])
  for p in a['pools']:
    if p['volume24hUsd']<-0.005: err.append('negative pool '+p['pairAddress'])
    if p['pairAddress'] in TOUCH and p.get('liquidityUsd') and p['volume24hUsd']>50*p['liquidityUsd']: err.append('wash pool counted '+p['pairAddress'])
if ct(row['combined24hUsd'])-ct(new['combined24hUsd'])!=rc: err.append('combined delta != removed')
if bad: err.append(f'{len(bad)} flagged venues fail exact per-execution validation (not removed)')
if re.search('helius',json.dumps(audit['selfTradeRule']),re.I): err.append('third-party ref')
# signatures of dropped txs (from the passes above; slot:index ids otherwise)
audit['dropTxs']=sorted(SG.get(k,str(k)) for k in DK)
os.makedirs(OUT,exist_ok=True); json.dump(audit,open(AF,'w'),indent=1)
T=OUT+f'{D}.json'; open(T,'w').write(raw); hsh=hashlib.sha256(raw.encode()).hexdigest()
if not err: open(OUT+f'{D}.ok','w').write(f'{hsh} {new["combined24hUsd"]} validators=pass')
print(json.dumps(dict(errors=err,base=row['combined24hUsd'],new=new['combined24hUsd'],removed=rc/100,pool=audit['removedByKind']['pool'],mm=audit['removedByKind']['mm'],
  wallets=len(audit['wallets']),top=audit['wallets'][:10],sha256=hsh,mem=mem()),indent=1))
