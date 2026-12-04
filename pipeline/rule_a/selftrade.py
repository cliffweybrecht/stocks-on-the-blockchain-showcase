# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""Chain-neutral self-trade (round-trip) rule, variant A (adopted 2026-11-10).

Unit: (wallet W, stock token T, venue V, ET day). V = a counted pool / singleton manager / MM-RFQ venue.
W = the holder whose stock balance changes in the tx (EVM: per-tx net of stock Transfer flows; Solana: token-account
owner delta). Pass-through routers net to 0 and are never W; atomic multi-venue arbitrage nets to 0 for the arber.
W's executions with V in T that day are dropped when ALL hold:
  1 not a liquidity provider: W is not a venue and was the direct counterparty of < K distinct non-venue wallets in T
  2 >= N buys and >= N sells of T between W and V
  3 flat: |bought-sold| <= F*max(bought,sold) for W<->V and for W's whole day in T (all venues)
  4 paired: >= P of W<->V trades form consecutive opposite-direction pairs of equal size (within TOL) within GAP seconds
Dropped $ are EXACT: each chain adapter supplies the counted USD of venue V's own executions in tx (pool swaps valued by the
chain's own row rule, MM fills at their counted fill USD); a tx shared with other traders drops only W's share of V's flow.

Trades only: a leg exists only where the venue had a counted execution in that tx (Swap event / MM fill); LP mint/burn/collect
and vault deposits/withdrawals are never legs. Venues valued by per-tx transfer flow (custom/prop-AMM) are passed as ('*',venue).
Inputs are plain "legs": (wallet, token, venue, tx, t_seconds, side(+1 W bought / -1 W sold), qty, share).
"""
import collections as C, json, hashlib, datetime
PARAMS_A=dict(variant='A',N=10,F=0.05,P=0.50,TOL=0.02,GAP=900,K=10)
RULE_TEXT=("self-trade rule A (per wallet x stock x venue x ET day): drop the wallet's executions with the venue when it is not a "
 "venue and has <10 distinct direct non-venue counterparties in the stock, made >=10 buys and >=10 sells with the venue, ended flat "
 "(|bought-sold| <= 5% of max, both with the venue and across its whole day in the stock), and >=50% of its trades with the venue form "
 "consecutive buy/sell pairs of equal size (within 2%) within 900 s; dropped USD = exact counted USD of the venue's executions in those txs "
 "(only the wallet's share when a tx has several traders)")
# 2026-12-03 cross-asset pool fix (adopted 2026-12-03, identical on all chains): in a pool whose counted
# volume is booked to a different token than the flagged one (two-stock pool), the flagged wallet's executions are removed from the
# counted token's row by the same exact counted USD, instead of removing $0. Params, the 50x wash rule and the $0-liquidity drop are unchanged.
RULE_TEXT=RULE_TEXT+("; in a two-stock pool whose counted volume is booked to the other stock, the flagged wallet's executions in those txs are "
 "removed from the counted stock's row by the same exact counted USD")
ZERO='0x'+'0'*40

class Legs:
  """Accumulates legs + direct p2p counterparts. Use from_net() per (tx,token) group of net balance changes."""
  def __init__(s,venues,kind=None,execs=None):
    # execs: set of (tx, venue) where the venue had a counted execution (pool Swap event / MM fill). Only those venue flows
    # are trades; a venue's flow in a tx without an execution (LP mint/burn/collect, deposits, withdrawals) is never a trade.
    s.VEN=set(venues); s.KIND=kind or {}; s.EX=execs; s.L=[]; s.P2P=C.defaultdict(set); s.G=C.Counter()
  def from_net(s,tx,tok,t,net,zero=(ZERO,)):
    """net: {address: signed qty change of stock tok in tx}. Venues = addresses in VEN; traders = everyone else (not zero/mint)."""
    vn={a:x for a,x in net.items() if x and a in s.VEN and (s.EX is None or (tx,a) in s.EX or ('*',a) in s.EX)}
    tn={a:x for a,x in net.items() if x and a not in s.VEN and a not in zero}
    for a,x in vn.items(): s.G[(a,tok)]+=abs(x)
    if len(tn)>1:
      for a,x in tn.items():
        q=s.P2P[(a,tok)]
        if len(q)<50: q.update(b for b,y in tn.items() if (y>0)!=(x>0))
    if not tn or not vn: return
    for sg in (1,-1):
      T={a:x*sg for a,x in tn.items() if x*sg>0}; V={a:-x*sg for a,x in vn.items() if -x*sg>0}
      if not T or not V: continue
      ST=sum(T.values()); SV=sum(V.values()); M=min(ST,SV)
      for w,x in T.items():
        for v,y in V.items():
          q=M*x/ST*y/SV
          s.L.append((w,tok,v,tx,t,sg,q,q/y))   # share = W's part of V's flow in this tx
  def add(s,w,tok,v,tx,t,side,qty,share=1.0): s.L.append((w,tok,v,tx,t,side,qty,share))

def _paired(seq,tol,gap):
  seq=sorted(seq); i=0; pr=0
  while i<len(seq)-1:
    (t1,a1),(t2,a2)=seq[i],seq[i+1]
    if (a1>0)!=(a2>0) and abs(abs(a1)-abs(a2))<=tol*max(abs(a1),abs(a2)) and t2-t1<=gap: pr+=1; i+=2
    else: i+=1
  return 2*pr/len(seq) if seq else 0.0

def evaluate(legs,p=PARAMS_A):
  """-> (flagged cells dict, drops list). drops: (wallet,token,venue,tx,share)."""
  cell=C.defaultdict(lambda:[0.0,0.0,0,0,[]]); wt=C.defaultdict(lambda:[0.0,0.0])
  for w,tok,v,tx,t,sg,q,sh in legs.L:
    c=cell[(w,tok,v)]; c[0 if sg>0 else 1]+=q; c[2 if sg>0 else 3]+=1; c[4].append((t,q*sg)); wt[(w,tok)][0 if sg>0 else 1]+=q
  flagged={}
  for (w,tok,v),(b,s_,nb,ns,seq) in cell.items():
    if w in legs.VEN or nb<p['N'] or ns<p['N']: continue
    if abs(b-s_)>p['F']*max(b,s_): continue
    B,S=wt[(w,tok)]
    if abs(B-S)>p['F']*max(B,S): continue
    k=len(legs.P2P.get((w,tok),()))
    if k>=p['K']: continue
    pr=_paired(seq,p['TOL'],p['GAP'])
    if pr<p['P']: continue
    flagged[(w,tok,v)]=dict(wallet=w,token=tok,venue=v,venueKind=legs.KIND.get(v,'pool'),buys=nb,sells=ns,flatPct=round(100*abs(b-s_)/max(b,s_),4),
      dayFlatPct=round(100*abs(B-S)/max(B,S),4),pairedShare=round(pr,4),directP2PCounterparties=k)
  drops=[(w,tok,v,tx,sh) for w,tok,v,tx,t,sg,q,sh in legs.L if (w,tok,v) in flagged]
  return flagged,drops

def apply(flagged,drops,usd_of,meta,cross_of=None):
  """usd_of(tx,venue,token)-> exact counted USD of the venue's executions in tx for token (0/None if not counted).
  cross_of(tx,venue,token)-> [(book_venue, counted_token, usd), ...]: exact counted USD of the venue's executions in tx that the row
  books to a DIFFERENT token (two-stock pool; book_venue = the row pool that carries it). Used only when usd_of is 0 (cross-asset fix,
  2026-12-03). A wallet's tx is removed at most once per (venue, counted token), so a wallet flagged on both tokens of one pool is
  never removed twice.
  -> audit dict with per-(venue,token) removed USD and per-wallet totals."""
  rem=C.Counter(); n=C.Counter(); byw=C.defaultdict(lambda:[0.0,0]); miss=0; seen=set(); pend=[]; xs=C.Counter(); xn=C.Counter()
  for w,tok,v,tx,sh in drops:
    if (w,tok,v,tx) in seen: continue
    seen.add((w,tok,v,tx))
    u=usd_of(tx,v,tok)
    if not u:
      if cross_of is not None: pend.append((w,tok,v,tx,sh))
      else: miss+=1
      continue
    x=u*min(1.0,sh); rem[(v,tok)]+=x; n[(v,tok)]+=1; byw[w][0]+=x; byw[w][1]+=1
    f=flagged[(w,tok,v)]; f['removedUsd']=f.get('removedUsd',0.0)+x; f['txs']=f.get('txs',0)+1
  # cross-asset pass (after every direct removal, so a tx the wallet already lost on the counted token's own cell is skipped)
  xseen=set()
  for w,tok,v,tx,sh in pend:
    hit=False
    for bv,y,u in (cross_of(tx,v,tok) or ()):
      if not u or y==tok or (w,y,v,tx) in seen or (w,y,v,bv,tx) in xseen: continue
      xseen.add((w,y,v,bv,tx)); hit=True
      x=u*min(1.0,sh); rem[(bv,y)]+=x; n[(bv,y)]+=1; byw[w][0]+=x; byw[w][1]+=1
      f=flagged[(w,tok,v)]; f['removedUsd']=f.get('removedUsd',0.0)+x; f['txs']=f.get('txs',0)+1
      f['crossAssetRemovedUsd']=f.get('crossAssetRemovedUsd',0.0)+x; f.setdefault('countedTokens',[])
      if y not in f['countedTokens']: f['countedTokens'].append(y)
      xs[(bv,y,tok)]+=x; xn[(bv,y,tok)]+=1
    if not hit: miss+=1
  for f in flagged.values():
    f['removedUsd']=round(f.get('removedUsd',0.0),2)
    if 'crossAssetRemovedUsd' in f: f['crossAssetRemovedUsd']=round(f['crossAssetRemovedUsd'],2)
  return dict(meta,rule=RULE_TEXT,params=PARAMS_A,generatedAt=datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z'),
    removedUsdTotal=round(sum(rem.values()),2),
    removedByKind={k:round(sum(u for (v,t),u in rem.items() if meta.get('kind',{}).get(v,'pool')==k),2) for k in ('pool','mm')},
    dropsWithoutCountedUsd=miss,
    crossAsset=dict(removedUsd=round(sum(xs.values()),2),byPool=[dict(venue=bv,countedToken=y,flaggedToken=t,usd=round(u,2),txs=xn[(bv,y,t)])
      for (bv,y,t),u in sorted(xs.items(),key=lambda x:-x[1])]),
    removedByVenueToken=[dict(venue=v,token=t,usd=round(u,2),txs=n[(v,t)]) for (v,t),u in sorted(rem.items(),key=lambda x:-x[1])],
    wallets=[dict(wallet=w,removedUsd=round(x[0],2),txs=x[1]) for w,x in sorted(byw.items(),key=lambda x:-x[1][0])],
    cells=sorted(flagged.values(),key=lambda f:-f.get('removedUsd',0))),rem

def sha(path): return hashlib.sha256(open(path,'rb').read()).hexdigest()
