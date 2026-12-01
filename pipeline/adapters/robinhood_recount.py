#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Paths and config were replaced with environment variables; see ../../.env.example. Not runnable on its own.
"""Recount fallback-pool day volume from onchain swap logs.

Usage: python3 recount.py DAY SNAPSHOT_JSON [--chain robinhood]
Inputs in cwd: logs-DAY.json.gz (fetchlogs.py), eth-DAY.json.gz (ethprice.py),
meta.json (pool tokens from onchain registration logs / token0()/token1(), meta_onchain.py), onchain_meta.json (tokens.py).
Writes out/DAY.json (row, same schema) and out/DAY.report.json.
"""
import json,gzip,sys,collections,statistics,copy,os
from datetime import datetime,timezone
day,snap=sys.argv[1],sys.argv[2]
PRICING=os.environ.get('PRICING','hourly'); assert PRICING in('hourly','dayvwap'),'PRICING must be hourly or dayvwap'; HOURLY=PRICING=='hourly'
NATIVE='0x'+'0'*40
WETH='0x0bd7d308f8e1639fab988df18a8011f41eacad73'
STABLES={'0x5fc5360d0400a0fd4f2af552add042d716f1d168'}  # canonical USDG only (docs.robinhood.com/chain/contracts); Circle lists no native USDC on 4663
STABLE_SYMS={'USDG','USDC','USDT','USDC.E','USDT0','DAI','PYUSD','USDE'}
T=dict(SWAP14='0x2b2a3235899b710d8c8736a97363ef9ece6c10d7f54ef0b1090117aff3b3928b',  # Swap(address indexed sender,uint256 amount0In,uint256 amount1In,uint256 amount0Out,uint256 amount1Out,uint256 x8,address indexed to): v2-style amounts at data words 0-3

 V2='0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822',
 SOLID='0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b',
 V3='0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67',
 PCS3='0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83',
 V4='0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f',
 PCSINF='0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237')
SWAP_TOPICS=set(T.values())
V4_MANAGERS={'0xd01c774d4a66408326bc65728ac5ae5aaf004032':'orvex-v4','0x8366a39cc670b4001a1121b8f6a443a643e40951':'uniswap-v4','0xee04c68742e6bf434be8039580d2e89bbe55bc6f':'pancake-infinity-cl'}
def s256(h):
  v=int(h,16); return v-(1<<256) if v>=1<<255 else v
def words(d): d=d[2:]; return [d[i:i+64] for i in range(0,len(d),64)]

L=json.load(gzip.open(f'logs-{day}.json.gz','rt')); S,E,A,B=L['range']; logs=L['logs']
meta=json.load(open('meta.json')); oc=json.load(open('onchain_meta.json'))
dec=oc['dec']; sym={**{v[k]['address']:v[k]['symbol'] for v in meta.values() for k in('base','quote')},**{k:v for k,v in oc.get('sym',{}).items() if v}}
# block->timestamp: linear interpolation between range ends is not exact; use eth logs' blocks map below
eth=json.load(gzip.open(f'eth-{day}.json.gz','rt'))
# ETH/USD VWAP per block bucket (we only need ETH price; bucket by 1/24 of the block range ~ hourly)
nb=24; bw=(B-A+1)/nb; ev=[[0,0] for _ in range(nb)]
for x in eth:
  w=words(x['d']); a0=abs(s256(w[0]))/1e18; a1=abs(s256(w[1]))/1e6
  i=min(nb-1,int((x['b']-A)/bw)); ev[i][0]+=a1; ev[i][1]+=a0
dayeth=sum(v[0] for v in ev)/sum(v[1] for v in ev)
ethp=[(v[0]/v[1] if v[1] else dayeth) for v in ev]
def eth_at(b): return ethp[min(nb-1,max(0,int((b-A)/bw)))]
def hidx(b): return min(nb-1,max(0,int((b-A)/bw)))  # same bucketing as eth_at

V4INIT=json.load(open('v4init.json')) if os.path.exists('v4init.json') else {}
PREFER=json.load(open('prefer-onchain.json')) if os.path.exists('prefer-onchain.json') else {'note':''}  # rule for every rebuilt day: onchain logs for every pool that has them  # {note}: onchain logs for every pool
V4EXTRA=json.load(open('v4extra.json')) if os.path.exists('v4extra.json') else {}  # pool ids verified onchain as Initialized on a v4/Infinity manager (no logs in day => exact 0)
def tokens_for(pool):
  if len(pool)==42:
    t=oc['pairs'].get(pool)
    if t and t[0] and t[1]: return t[0].lower(),t[1].lower()
  if pool in V4INIT: return tuple(V4INIT[pool])  # from PoolManager Initialize event
  m=meta.get(pool)
  if m:
    a,b=m['base']['address'],m['quote']['address']
    return tuple(sorted([a,b]))  # v4 / infinity currency0 < currency1
  return None
NOT_STABLE={'0x0453dcf836dc35da9f8523ea2bb928268f16f073','0x3ae0689f64b8a7683d06a9e358d7346dc5e71e18','0x147d436a2f253cc8e8d52efb18a6ba6f9e827e5a','0xf268f0f4612a050bbc1d48633a0a859cf28b030f','0x8fd3be0d7d6970d95bfd2f5d954b7f8307d80123'}  # 'Upsidedowncat' (symbol USDC, 18 dec, 1B fixed supply): not a $1 stablecoin
def is_stable(t): return t in STABLES  # address allowlist only; symbol matching admitted 18-dec 1B-supply spoof 'USDC'/'USDG'/'PYUSD' tokens (NOT_STABLE)

by_addr=collections.defaultdict(list); by_id=collections.defaultdict(list)
for l in logs:
  by_addr[l['address'].lower()].append(l)
  if len(l['topics'])>1: by_id[l['topics'][1].lower()].append(l)

def swaps(pool):
  """-> (kind, [(block, raw0, raw1)], other_topics) ; raw amounts absolute"""
  out=[]; other=collections.Counter(); kind=None
  if len(pool)==42:
    for l in by_addr.get(pool,[]):
      t=l['topics'][0]; w=words(l['data']); b=int(l['blockNumber'],16)
      if t in (T['V2'],T['SOLID'],T['SWAP14']):
        i0,i1,o0,o1=(int(x,16) for x in w[:4]); out.append((b,abs(i0-o0),abs(i1-o1))); kind='v2'
      elif t in (T['V3'],T['PCS3']):
        out.append((b,abs(s256(w[0])),abs(s256(w[1])))); kind='v3'
      else: other[t]+=1
  elif pool.startswith(EKCORE+'-'):
    if not os.path.exists(f'ekubo-{day}.json.gz'): return None,[],{'ekubo logs not fetched':1}
    return 'ekubo-core',EK.get(pool.split('-')[1],[]),other
  else:
    pid=pool.split('-')[-1]
    for l in by_id.get(pid,[]):
      t=l['topics'][0]; w=words(l['data']); b=int(l['blockNumber'],16)
      if t in (T['V4'],T['PCSINF']) and l['address'].lower() in V4_MANAGERS:
        out.append((b,abs(s256(w[0])),abs(s256(w[1])))); kind=V4_MANAGERS[l['address'].lower()]
      else: other[(l['address'].lower(),t)]+=1
  return kind,out,other

XF=json.load(gzip.open(f'xfer-{day}.json.gz','rt')) if os.path.exists(f'xfer-{day}.json.gz') else {'pools':[],'transfers':[]}
XPOOLS=set(XF['pools']); xflow=collections.defaultdict(lambda:collections.defaultdict(lambda:collections.defaultdict(int)))  # pool->tx->token->net in
xblock={}
for t in XF['transfers']:
  for pool,sg in ((t['to'],1),(t['from'],-1)):
    if pool in XPOOLS: xflow[pool][t['tx']][t['address']]+=sg*t['v']; xblock[t['tx']]=t['b']
from Crypto.Hash import keccak
from rpc import call as _call
# missing/None token decimals (tokens.py stores None when its eth_call failed, e.g. RPC throttling): read decimals() onchain with retries; cached in dec-onchain.json. A token whose decimals() truly reverts stays None -> pool reported unresolved with reason, never estimated.
def _fill_decimals():
  import time
  C=json.load(open('dec-onchain.json')) if os.path.exists('dec-onchain.json') else {}
  T=set()
  for v in oc.get('pairs',{}).values():
    if v: T.update(x for x in v if x)
  for v in meta.values():
    for k in ('base','quote'):
      if isinstance(v.get(k),dict) and v[k].get('address'): T.add(v[k]['address'].lower())
  for v in V4INIT.values(): T.update(x.lower() for x in v if x)
  T.update(t['address'] for t in XF['transfers'] if t['to'] in XPOOLS or t['from'] in XPOOLS)
  need=sorted(t for t in T if dec.get(t) is None and t!='0x'+'0'*40)
  n=0
  for t in need:
    if t in C and C[t] is not None: dec[t]=C[t]; continue
    for k in range(4):
      try:
        r=_call('eth_call',[{'to':t,'data':'0x313ce567'},'latest'])
        C[t]=int(r,16) if r and r!='0x' and len(r)>2 else None; break
      except Exception as e:
        C[t]=None; time.sleep(2*(k+1))
    if C[t] is not None: dec[t]=C[t]; n+=1
  if need: json.dump(C,open('dec-onchain.json','w')); print('decimals filled onchain',n,'of',len(need),file=sys.stderr)
_fill_decimals()
V4EXIST=json.load(open('v4exist.json')) if os.path.exists('v4exist.json') else {}
def v4_exists(pid):
  if pid not in V4EXIST:
    h=keccak.new(digest_bits=256); h.update(bytes.fromhex(pid[2:])+(6).to_bytes(32,'big'))
    r=_call('eth_call',[{'to':'0x8366a39cc670b4001a1121b8f6a443a643e40951','data':'0x1e2eaeaf'+h.hexdigest()},'latest'])
    V4EXIST[pid]=int(r,16)!=0; json.dump(V4EXIST,open('v4exist.json','w'))
  return V4EXIST[pid]
def xfer_usd(pool):
  tot=0.0; n=0
  for tx,fl in xflow[pool].items():
    fl={t:v for t,v in fl.items() if v}
    if not fl: continue
    if any(dec.get(t) is None for t in fl): return None,'transfer method: token decimals unreadable',0
    amt={t:abs(v)/10**dec[t] for t,v in fl.items()}
    st=[t for t in amt if is_stable(t)]; we=[t for t in amt if t in (WETH,NATIVE)]; pr=[t for t in amt if t in price]
    if st: u=max(amt[t] for t in st)
    elif we: u=max(amt[t] for t in we)*eth_at(xblock[tx])
    elif pr and HOURLY:
      _c=[(amt[t]*sp[0],sp[1]) for t in pr for sp in (stock_at(t,xblock[tx]),)]; u,_h=max(_c,key=lambda c:c[0]); SCNT[pool][0 if _h else 1]+=1
    elif pr: u=max(amt[t]*price[t] for t in pr)
    else: return None,'transfer method: no USD price path for '+','.join(str(sym.get(t)) for t in amt),0
    tot+=u; n+=1
  return tot,n

EKCORE='0x00000000000014aa86c5d3c41765bb24e11bd701'
EK=collections.defaultdict(list)
if os.path.exists(f'ekubo-{day}.json.gz'):
  for x in json.load(gzip.open(f'ekubo-{day}.json.gz','rt')):
    d=x['d'][2:]; bu=d[104:168]
    def _s(h):
      v=int(h,16); return v-(1<<128) if v>=1<<127 else v
    EK['0x'+d[40:104]].append((x['b'],abs(_s(bu[:32])),abs(_s(bu[32:]))))
SELF_EMIT_DEX={'metric-poolcreated'}  # pools (registered by the Metric factory's PoolCreated, disccache.py) that emit their own swap events from the pool address
def dexkind(pool): return str(DEXOF.get(pool,'')).split(':')[0]

rows=json.load(open(snap)); rec=[r for r in rows['records'] if r['date']==day][0]
FALLBACK=()  # no aggregator-sourced pool rows exist any more; every pool is 'onchain-discovered' (registered by an onchain creation log)
# discovered pools (discover.py -> disc-DAY.json): appended to the day's universe and recounted onchain; never estimated
DISC=f'disc-{day}.json'
if os.path.exists(DISC):
  rec=copy.deepcopy(rec); _as={x['address'].lower():x for x in rec['assets']}
  for d in json.load(open(DISC))['new']:
    x=_as.get(d['asset'].lower())
    if not x:
      x=_as[d['asset'].lower()]={'address':d['asset'],'symbol':d['symbol'],'issuer':d['issuer'],'instrumentKind':d['instrumentKind'],'volume24hUsd':0.0,'displayedLiquidityUsd':None,'pools':[]}; rec['assets'].append(x)
    x['pools'].append({'pairAddress':d['pool'],'dexId':d['kind']+':'+d['emitter'],'volume24hUsd':0.0,'liquidityUsd':d.get('liquidityUsd'),'source':'onchain-discovered','createdBlock':d['created']})
# pass 1: per-token day VWAP from stable/ETH-quoted swaps in all pools we have logs for
tv=collections.defaultdict(lambda:[0.0,0.0]); tv2=collections.defaultdict(lambda:[0.0,0.0])
th=collections.defaultdict(lambda:collections.defaultdict(lambda:[0.0,0.0])); th2=collections.defaultdict(lambda:collections.defaultdict(lambda:[0.0,0.0]))  # hourly: token->bucket->[usd,qty]
allpools=[(a['address'].lower(),p) for a in rec['assets'] for p in a['pools']]+[(p['address'].lower(),p) for k in('excludedPools','noClosedDayData') for p in rec.get(k) or []]
decoded={}
DEXOF={p['pairAddress'].lower():p['dexId'] for _,p in allpools}
for _,p in allpools:
  pool=p['pairAddress'].lower()
  if pool in decoded: continue
  tk=tokens_for(pool); kind,sw,other=swaps(pool); decoded[pool]=(tk,kind,sw,other)
  if p.get('source')=='onchain-discovered':
    if tk and None not in (dec.get(tk[0]),dec.get(tk[1])):
      for b,r0,r1 in sw:
        x0=r0/10**dec[tk[0]]; x1=r1/10**dec[tk[1]]
        for (ta,xa),(tb,xb) in (((tk[0],x0),(tk[1],x1)),((tk[1],x1),(tk[0],x0))):
          if not is_stable(ta) and ta not in (WETH,NATIVE):
            usd = xb if is_stable(tb) else (xb*eth_at(b) if tb in (WETH,NATIVE) else None)
            if usd:
              tv2[ta][0]+=usd; tv2[ta][1]+=xa
              if HOURLY: _h=th2[ta][hidx(b)]; _h[0]+=usd; _h[1]+=xa
    continue  # discovered pools are valued but do not feed the stock day VWAP (keeps the established price basis; unvetted/wash pools cannot move it)
  if not tk or None in (dec.get(tk[0]),dec.get(tk[1])): continue
  for b,r0,r1 in sw:
    x0=r0/10**dec[tk[0]]; x1=r1/10**dec[tk[1]]
    for (ta,xa),(tb,xb) in (((tk[0],x0),(tk[1],x1)),((tk[1],x1),(tk[0],x0))):
      if is_stable(ta) or is_stable(tb): 
        if not is_stable(ta) and not is_stable(tb): pass
      if not is_stable(ta) and ta not in (WETH,NATIVE):
        usd = xb if is_stable(tb) else (xb*eth_at(b) if tb in (WETH,NATIVE) else None)
        if usd:
          tv[ta][0]+=usd; tv[ta][1]+=xa
          if HOURLY: _h=th[ta][hidx(b)]; _h[0]+=usd; _h[1]+=xa
price={t:v[0]/v[1] for t,v in tv.items() if v[1]>0}
# tokens with no USDG/WETH trade in snapshot pools: ET-day VWAP from onchain USDG/WETH-leg swaps in any RH pool, discovered pools included (no aggregator prices)
PRICE_FROM_DISCOVERED={t:v[0]/v[1] for t,v in tv2.items() if v[1]>0 and t not in price}; price.update(PRICE_FROM_DISCOVERED)
# hourly stock prices: snapshot-pool hourly VWAP; tokens priced only from discovered pools use the discovered-pool hourly VWAP (discovered pools never feed tokens with snapshot-pool trades)
hprice={}
if HOURLY:
  for t,hb in th.items():
    if t in price and t not in PRICE_FROM_DISCOVERED: hprice[t]={i:v[0]/v[1] for i,v in hb.items() if v[1]>0}
  for t in PRICE_FROM_DISCOVERED: hprice[t]={i:v[0]/v[1] for i,v in th2[t].items() if v[1]>0}
SCNT={}  # pool -> [hourly, dayfb] stock-priced swap counts (hourly mode)
def stock_at(t,b):  # -> (price, used_hourly): same-ET-hour VWAP bucket of block b if t traded in it, else day VWAP
  p=hprice.get(t,{}).get(hidx(b))
  return (p,True) if p is not None else (price[t],False)

NAMES=json.load(open('topicnames.json'))
NAMES.setdefault('0x98636036cb66a9c19a37435efc1e90142190214e8abeb821bdba3f2990dd4c95',['Initialize(uint160,int24)']); NAMES.setdefault('0x973d8d92bb299f4af6ce49b52a8adb85ae46b9f214c4c4fc06ac77401237b133',['SetFeeProtocol(uint8,uint8,uint8,uint8)'])  # keccak-verified
NAMES.setdefault('0x0e7d070a63c6cf2ec01badac5543ae7bcd84ceebe76073c704e7f3e356f4f194',['SpreadFeeUpdated(uint24)'])  # keccak-verified fee-parameter event
NAMES.setdefault('0x1cf3b03a6cf19fa2baba4df148e9dcabedea7f8a5c07840e207e5c089be95d3e',['BeaconUpgraded(address)'])  # proxy upgrade, not a swap
NAMES.setdefault('0xb3159fed3ddfba67bae294599eafe2d0ec98c08bb38e0e5fb87d33154b6e05aa',['SetFeeProtocol(uint32,uint32,uint32,uint32)'])  # keccak-verified PancakeV3-style fee config, not a swap
NONSWAP=('Burn(','Collect(','Mint(','Sync(','Transfer(','Approval(','CollectFees(','CollectProtocol(','SwapFee(address','LiquidityRemoved(','LiquidityAdded(','Fee(uint16','FeeAdjustment(','BinAdditionalFees','IncreaseObservation','PauseLevelUpdated','Initialized(','Initialize(','BidAskRef','ModifyLiquidity(','ProtocolFeesCollected','CreatorFeeRecipient','FeesSwept','DepositedToBin','WithdrawnFromBin','ExcessTokens','SnipeTaxExempted','PoolFeesSwept(','SetFees(','Donate(','Release(','ProtocolFeeUpdated(','SpreadFeeUpdated(','SetFeeProtocol(','BeaconUpgraded(')
# Oracle observation events (no token movement): emitted only inside observe(bytes32) (sel 0xa852aaa4) txs sent to 0xa1018c1d..; receipt-verified 2026-11-03 (4 txs:
# value 0, no ERC20 Transfer, no PoolManager event). 0x6308..4118 topic 0x1eb3dc41: (bytes32 indexed poolId, int24 tick, uint timestamp); 0xa101..ca83 topic 0x70edcc35: (poolId, caller, 1). Exact pair match only.
NONSWAP_PAIRS={('0x630853c520f00e712268a3d55a376a267c7c4118','0x1eb3dc416a378d6df58cc0c12c1dfab14bec0941f50122bdf5696a1f69e82f27'),('0xa1018c1d9655292a2de0f7dea9a0f848eaa8ca83','0x70edcc3530837a58dd423063997ada67c212d60e3841eb6a81f38db7ef0da06d')}
def nonswap(t):
  if isinstance(t,tuple) and t in NONSWAP_PAIRS: return True
  t=t[1] if isinstance(t,tuple) else t
  n=(NAMES.get(t) or [''])[0]
  return bool(n) and n.startswith(NONSWAP)
def usd_of(pool):
  tk,kind,sw,other=decoded[pool]
  if HOURLY: SCNT[pool]=[0,0]
  if kind=='ekubo-core' and not sw: return 0.0,'no Ekubo core swap logs for pool id in ET day','ekubo-core',0
  if len(pool)==42 and not tk and not sw and not other and dexkind(pool) in SELF_EMIT_DEX:
    return 0.0,'no logs from pool contract in ET day (pool emits its own swap events)','no-swaps',0
  if len(pool)==42 and not tk and not sw and other and all(nonswap(k) for k in other) and dexkind(pool) in SELF_EMIT_DEX:
    return 0.0,'only non-swap events from pool contract in ET day','no-swaps',0
  if pool in XPOOLS:
    r=xfer_usd(pool)
    if r[0] is None: return None,r[1],'custom',0
    return r[0],'per-tx net ERC20 Transfer flow of the pool (stable side; else WETH x hourly VWAP; else stock x '+('same-ET-hour VWAP, day VWAP fallback' if HOURLY else 'day VWAP')+')','custom-transfer-flow',r[1]
  if not sw and not other and len(pool)==66 and v4_exists(pool): return 0.0,'no Swap logs on Uniswap v4 PoolManager in ET day (pool exists)','uniswap-v4',0
  if not tk: return None,'no token pair (pool not resolvable onchain)',kind,0
  if None in (dec.get(tk[0]),dec.get(tk[1])): return None,'token decimals unreadable',kind,0
  if kind is None and other and all(nonswap(k) for k in other) and (len(pool)==42 and tk or len(pool)==66 and (any(isinstance(k,tuple) and k[0] in V4_MANAGERS for k in other) or v4_exists(pool))):
    return 0.0,'only non-swap events (liquidity/fees) in ET day','no-swaps',0
  if kind is None and other: return None,'unsupported event(s): '+', '.join(str(k) for k in list(other)[:4]),kind,0
  if kind is None and not other and not (len(pool)==42 or pool in V4EXTRA or (dexkind(pool) in ('v4-initialize','pcs-infinity-initialize'))):
    return None,'no logs and pool type has no decoder (singleton/custom DEX)',kind,0
  tot=0.0; how=set()
  for b,r0,r1 in sw:
    x0=r0/10**dec[tk[0]]; x1=r1/10**dec[tk[1]]
    if is_stable(tk[0]) or is_stable(tk[1]): tot+= x0 if is_stable(tk[0]) else x1; how.add('stable-side')
    elif tk[0] in (WETH,NATIVE) or tk[1] in (WETH,NATIVE):
      tot+= (x0 if tk[0] in (WETH,NATIVE) else x1)*eth_at(b); how.add('weth-side x onchain WETH/USDG hourly VWAP')
    elif tk[0] in price or tk[1] in price:
      if HOURLY:
        _t,_x=(tk[0],x0) if tk[0] in price else (tk[1],x1); _p,_h=stock_at(_t,b); tot+=_x*_p; SCNT[pool][0 if _h else 1]+=1; how.add('stock-side x onchain same-ET-hour VWAP (day VWAP fallback)')
      else: tot+= x0*price[tk[0]] if tk[0] in price else x1*price[tk[1]]; how.add('stock-side x onchain day VWAP')
    else: return None,f'no USD price path for {sym.get(tk[0])}/{sym.get(tk[1])}',kind,0
  return tot,'+'.join(sorted(how)) or 'no swaps',kind or ('v2/v3' if len(pool)==42 else 'v4'),len(sw)

LIQF=f'liqend-{day}.json'; ENDLIQ=json.load(open(LIQF)) if os.path.exists(LIQF) else None
NEED={}
def endliq_usd(pool):
  r=ENDLIQ.get(pool)
  if r is None: return None,'no end-block liquidity computed'
  if 'error' in r: return None,r['error']
  tk=decoded[pool][0] or r.get('tk')
  def px(t):
    if is_stable(t): return 1.0
    if t in (WETH,NATIVE): return ethp[-1]
    if HOURLY and t in hprice and (nb-1) in hprice[t]: return hprice[t][nb-1]
    return price.get(t)
  if dec.get(tk[0]) is None or dec.get(tk[1]) is None: return None,'end-block liquidity: token decimals unreadable onchain'
  a0=r['r0']/10**dec[tk[0]]; a1=r['r1']/10**dec[tk[1]]; p0,p1=px(tk[0]),px(tk[1])
  if p0 is None and p1 is None: return None,'end-block liquidity computed but neither side priced'
  u=(a0*p0+a1*p1) if (p0 is not None and p1 is not None) else 2*(a0*p0 if p0 is not None else a1*p1)
  return u,r['method']
def is_wash(pool,v,oldliq,info):
  """-> (wash?, liq used, reason). ENDLIQ mode: liquidity at the ET end block (stable 1, ETH last-hour VWAP, stock last-hour VWAP with day VWAP fallback (PRICING=hourly; day VWAP in dayvwap mode); 2x a single priced side)."""
  if v: NEED[pool]={'pool':pool,'tk':decoded[pool][0],'kind':decoded[pool][1],'v':v}
  if ENDLIQ is None:
    return bool(oldliq and oldliq>0 and v>50*oldliq),oldliq,None
  if not v: return False,None,None
  u,how=endliq_usd(pool)
  info['endBlockLiquidityMethod']=how
  if u is None:
    info['endBlockLiquidityUsd']=None; info['noEndLiq']=how
    rep.setdefault('liqFlags',[]).append({'pool':pool,'usd':round(v,2),'reason':how}); return True,None,None  # excluded, not estimated (every counted pool must have end-block liquidity)
  info['endBlockLiquidityUsd']=round(u,2)  # rounded for output only; the test below uses full-precision v and u
  if u>0 and 40*u<v<60*u: rep.setdefault('washMargin',[]).append({'pool':pool,'volumeUsdRaw':v,'endLiqUsdRaw':u,'ratioRaw':v/u,'wash':v>50*u})
  if round(u,2)==0: return v>0,0.0,None  # end-block liquidity below one cent shows as $0.00: zero-liquidity rule (no counted pool may show $0.00 end-block liquidity)
  return v>50*u,u,None
new=copy.deepcopy(rec); rep={'day':day,'blocks':[A,B],'etDay':[S,E],'ethVwap':dayeth,'recounted':[],'unresolved':[],'spot':[],'washExcluded':[],'restored':[]}
newexcl=[]; unres=[]; old_excl={p['pairAddress'].lower():p for p in rec.get('excludedPools') or []}
for a in new['assets']:
  keep=[]
  for p in a['pools']:
    pool=p['pairAddress'].lower()
    if p['source']!='onchain-discovered': raise SystemExit('FATAL: pool %s has source %r; every pool must come from an onchain creation log (no aggregator data)'%(pool,p['source']))
    if p['source'] in FALLBACK or p['source']=='onchain-discovered':
      v,how,kind,n=usd_of(pool)
      if v is None and p['source']=='onchain-discovered':
        e=dict(p,address=a['address'],symbol=a['symbol'],volume24hUsd=None,source='onchain-swap-logs-et',reason='discovered pool not valued exactly (excluded, not estimated): '+how); newexcl.append(e); rep.setdefault('discoveredExcluded',[]).append(e); continue
      if v is None:
        u={'address':a['address'],'pairAddress':p['pairAddress'],'dexId':p['dexId'],'symbol':a['symbol'],'oldFallbackUsd':p['volume24hUsd'],'oldSource':p['source'],'liquidityUsd':p.get('liquidityUsd'),'reason':how}
        rep['unresolved'].append(dict(u,pool=pool,oldUsd=p['volume24hUsd'])); unres.append(u); continue
      liq=p.get('liquidityUsd')
      q=dict(p,volume24hUsd=round(v,2),source='onchain-swap-logs-et',method='onchain',onchainPricing=how,swapCount=n)
      rep['recounted'].append({'pool':pool,'symbol':a['symbol'],'dexId':p['dexId'],'old':p['volume24hUsd'],'new':round(v,2),'swaps':n,'pricing':how})
      info={}; w,wl,_=is_wash(pool,v,liq,info); q.update(info)
      if w:
        e=dict(q,address=a['address'],symbol=a['symbol'],reason=(f'wash: day volume {v/wl:.0f}x '+('end-block ' if ENDLIQ is not None else '')+'liquidity (> 50x)') if wl else 'wash: day volume with zero end-block liquidity'); newexcl.append(e); rep['washExcluded'].append(e); continue
      if p['source']=='onchain-discovered':
        q['discovered']=True
        if not liq and ENDLIQ is None: q['washRule']='not applied: no liquidity source for pool'
        rep.setdefault('discovered',[]).append({'pool':pool,'symbol':a['symbol'],'usd':round(v,2),'swaps':n,'liq':liq})
      keep.append(q); continue
    keep.append(p)
  a['pools']=keep
assets={a['address'].lower():a for a in new['assets']}
assert not old_excl, 'input snapshot must not carry excludedPools (the universe is onchain-registered pools only)'
# noClosedDayData pools: verify zero onchain swaps inside the ET day
for p in rec.get('noClosedDayData') or []:
  v,how,kind,n=usd_of(p['pairAddress'].lower()); p['onchainDayUsd']=None if v is None else round(v,2)
  if v: rep['unresolved'].append({'pool':p['pairAddress'],'symbol':p['symbol'],'oldUsd':0,'reason':f'late-run excluded but onchain shows ${v:,.0f} in the ET day (left excluded)'})
for e in newexcl:
  if e.get('noEndLiq'): e['reason']='excluded, not estimated: exact end-block liquidity not computable ('+e['noEndLiq']+')'
rep['noEndLiqExcluded']=[e for e in newexcl if e.get('noEndLiq')]; rep['washExcluded']=[e for e in rep['washExcluded'] if not e.get('noEndLiq')]
new['unresolvedPools']=unres; new['unresolvedFallbackUsdNotCounted']=round(sum(u['oldFallbackUsd'] or 0 for u in unres),2)
new['excludedPools']=newexcl; new['excludedVolumeUsd']=round(sum(p.get('volume24hUsd') or 0 for p in newexcl),2)
# $0-volume pools are not counted rows: listed in zeroVolumePools (count in zeroVolumePoolCount)
_zv=[]
for a in new['assets']:
  _k=[]
  for p in a['pools']:
    if p.get('volume24hUsd'): _k.append(p)
    else: _zv.append({'address':a['address'],'symbol':a['symbol'],'pairAddress':p['pairAddress'],'dexId':p.get('dexId'),'source':p.get('source'),'note':p.get('onchainPricing')})
  a['pools']=_k
new['zeroVolumePools']=_zv; new['zeroVolumePoolCount']=len(_zv)
# liquidity fields are onchain: pool liquidityUsd = its exact end-block liquidity (endBlockLiquidityUsd); asset displayedLiquidityUsd = sum over its counted pools (no aggregator liquidity)
for a in new['assets']:
  for p in a['pools']:
    if p.get('endBlockLiquidityUsd') is not None: p['liquidityUsd']=p['endBlockLiquidityUsd']
  a['displayedLiquidityUsd']=round(sum(p.get('endBlockLiquidityUsd') or 0 for p in a['pools']),2) if ENDLIQ is not None else None
for p in new['excludedPools']:
  if p.get('endBlockLiquidityUsd') is not None: p['liquidityUsd']=p['endBlockLiquidityUsd']
# stable-side valuations: record the stable token address used (address allowlist)
for a in new['assets']:
  for p in a['pools']:
    _pr=str(p.get('onchainPricing') or '')
    if _pr=='stable-side' or _pr.startswith('per-tx net ERC20'):
      _tk=(decoded.get(p['pairAddress'].lower()) or (None,))[0] or []
      _st=[t for t in _tk if t and is_stable(t)]
      if _st: p['stableToken']=_st[0]
rep['countedWithoutEndLiq']=[p['pairAddress'] for a in new['assets'] for p in a['pools'] if p.get('endBlockLiquidityUsd') is None] if ENDLIQ is not None else None
lane={'equity':'publicEquity24hUsd','etf':'etfIndex24hUsd','private':'private24hUsd','preipo':'private24hUsd'}
cnt={'equity':'publicPoolCount','etf':'etfPoolCount','private':'preipoPoolCount','preipo':'preipoPoolCount'}
for k in set(lane.values())|set(cnt.values()): new[k]=0
for a in new['assets']:
  a['volume24hUsd']=round(sum(p['volume24hUsd'] or 0 for p in a['pools']),2)
  new[lane[a['instrumentKind']]]+=a['volume24hUsd']; new[cnt[a['instrumentKind']]]+=len(a['pools'])
for k in set(lane.values()): new[k]=round(new[k],2)
new['combined24hUsd']=round(new['publicEquity24hUsd']+new['etfIndex24hUsd']+new['private24hUsd'],2)
new['withVolumeEquityCount']=sum(1 for a in new['assets'] if a['instrumentKind']=='equity' and a['volume24hUsd'])
_iss=collections.defaultdict(lambda:collections.defaultdict(float))
for a in new['assets']: _iss[(a.get('issuer') or 'rhj').lower()][lane[a['instrumentKind']]]+=a['volume24hUsd']
if any(x!='rhj' for x in _iss) and new.get('issuers') is not None:
  for x in sorted(_iss):
    if x not in {i['issuer'] for i in new['issuers']}: new['issuers'].append({'issuer':x})
for i in new.get('issuers') or []:
  i['withVolumeEquityCount']=sum(1 for a in new['assets'] if (a.get('issuer') or 'rhj').lower()==i['issuer'].lower() and a['instrumentKind']=='equity' and a['volume24hUsd'])
  for k in set(lane.values()): i[k]=round(_iss[i['issuer'].lower()][k],2)
  i['combined24hUsd']=round(i['publicEquity24hUsd']+i['etfIndex24hUsd']+i['private24hUsd'],2)
if HOURLY:  # per-pool stock-pricing counts on output rows (SCNT holds the last usd_of call per pool)
  def _sc(p):
    c=SCNT.get(p['pairAddress'].lower())
    if c and (c[0] or c[1]): p['stockPriceHourlySwaps']=c[0]; p['stockPriceDayFallbackSwaps']=c[1]
  for a in new['assets']:
    for p in a['pools']: _sc(p)
  for p in new['excludedPools']: _sc(p)
  _cnt=[p for a in new['assets'] for p in a['pools']]
  rep['stockPricing']={'hourly':sum(c[0] for c in SCNT.values()),'dayFallback':sum(c[1] for c in SCNT.values()),'countedHourly':sum(p.get('stockPriceHourlySwaps',0) for p in _cnt),'countedDayFallback':sum(p.get('stockPriceDayFallbackSwaps',0) for p in _cnt)}
nunres=len([u for u in rep['unresolved'] if u.get('oldUsd')])
new['volumeSource']='onchain-swap-logs-et'
new['barMethod']='onchain'
new['onchainRecount']={'blocks':[A,B],'rpc':os.environ.get('ROBINHOOD_RPC_URL','public Robinhood Chain RPC'),'poolsRecounted':sum(1 for a in new['assets'] for p in a['pools'] if p.get('source')=='onchain-swap-logs-et'),'unresolvedPools':len(rep['unresolved']),'unresolvedFallbackUsd':round(sum(u['oldUsd'] or 0 for u in rep['unresolved']),2),'ethUsdVwap':round(dayeth,2),
 'note':'All counted pools recounted from Swap event logs in the America/New_York day block range. USD = stable side; else WETH/ETH side x hourly VWAP of the onchain USDG/WETH 0.01% Uniswap v3 pool; else stock side x that stock token\'s onchain day VWAP from stable/WETH pairs. Wash rule (>50x liquidity) applied to recounted volume. Pools that cannot be recounted exactly are NOT counted (no rolling-24h fallback remains); they are listed in unresolvedPools with the reason and their old fallback value. Custom pools without a standard Swap event are valued by the per-transaction net ERC20 Transfer flow into/out of the pool in their swap transactions.',
 'generatedAt':datetime.now(timezone.utc).isoformat().replace('+00:00','Z')}
if HOURLY:
  new['onchainRecount']['note']=new['onchainRecount']['note'].replace("else stock side x that stock token's onchain day VWAP from stable/WETH pairs.","else stock side x that stock token's onchain VWAP for the same ET hour (block-range hour bucket, as for WETH) from USDG/WETH pairs, falling back to its onchain day VWAP when it had no USDG/WETH trade that hour.")
  new['onchainRecount']['stockPricedSwapsHourly']=rep['stockPricing']['countedHourly']; new['onchainRecount']['stockPricedSwapsDayFallback']=rep['stockPricing']['countedDayFallback']
new['generatedAt']=new['onchainRecount']['generatedAt']
# main's closed-day fields: this recount runs after the ET day closed; noClosedDayData kept from the snapshot (each re-verified onchain above)
new['lateRun']=True; new['noClosedDayData']=rec.get('noClosedDayData') or []; new['noClosedDayDataUsd']=round(sum(e.get('volume24hUsd') or 0 for e in new['noClosedDayData']),2) if new['noClosedDayData'] else None
json.dump(list(NEED.values()),open(f'liqneed-{day}.json','w'))
if ENDLIQ is not None:
  new['onchainRecount']['washLiquidity']='50x rule uses each pool\'s exact liquidity at the ET day end block %d: v2/v3/solidly balanceOf(pool) rolled back by Transfer logs after the end block; v4/infinity ModifyLiquidity replay at the last Swap price <= end block. USD: stable=1, WETH/ETH=last-hour onchain VWAP, stock=day VWAP; one priced side doubled. Pools whose end-block liquidity cannot be computed exactly are excluded from the count, not estimated (reason recorded).'%B
  if HOURLY: new['onchainRecount']['washLiquidity']=new['onchainRecount']['washLiquidity'].replace('stock=day VWAP','stock=last-hour onchain VWAP (day VWAP fallback)')
  new['onchainRecount']['liquidityFlags']=len(rep.get('liqFlags',[]))
os.makedirs('out',exist_ok=True)
json.dump(new,open(f'out/{day}.json','w'),indent=1)
rep['old']=rec['combined24hUsd']; rep['new']=new['combined24hUsd']
rep['oldFallbackUsd']=sum(r['old'] or 0 for r in rep['recounted']); rep['newOnchainUsd']=sum(r['new'] for r in rep['recounted'])
json.dump(rep,open(f'out/{day}.report.json','w'),indent=1)
print(f"{day} old={rec['combined24hUsd']:,.0f} new={new['combined24hUsd']:,.0f} recounted={len(rep['recounted'])} restored={len(rep['restored'])} wash={len(rep['washExcluded'])} fallback ${rep['oldFallbackUsd']:,.0f} -> onchain ${rep['newOnchainUsd']:,.0f}; unresolved={len(rep['unresolved'])} (${new['onchainRecount']['unresolvedFallbackUsd']:,.0f})")
