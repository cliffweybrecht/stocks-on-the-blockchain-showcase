#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""BNB rule-A guard runner (added 2026-11-16; same G1-G4 as base.py/rh.py, no change to the rule, params, removed USD or row).
usage: bnb_guard.py DAY [--write]
Runs after adapters/bnb.py has written selftrade-A/bnb/{DAY.json, audit-DAY.json, DAY.ok}. Read-only on every input, no RPC.
Rebuilds the adapter's venue set (VEN) and the venues with >= 1 execution exactly as adapters/bnb.py does (same files, same rules),
then: G1 coverage (counted row pool -> rule-A venue: 42-char pool = itself, or its venue vault for venue4/elf6 contracts;
66-char v4/Infinity pool id -> token holder of the singleton that emitted its Swap), G2 on the audit's flagged cells,
G3 from the adapter's own zero-USD drop classification (audit.zeroUsdByReason), G4 drift vs guard/baseline-bnb.json.
--write adds audit['ruleAGuard'] (the row file and its .ok are untouched, so landed bytes stay identical)."""
import json, gzip, sys, os, hashlib, collections as C, re, resource, bisect
sys.path.insert(0, WS+'/selftrade'); sys.path.insert(0, WS+'/selftrade/adapters'); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ijson; from evmcommon import stream_logs, net_groups, tr_logs; import ruleA_guard as G, selftrade as ST
D = sys.argv[1]; WRITE = '--write' in sys.argv
N = WS+'/bnb-volume/recount/nq/'; W = N + D + '/'; MMD = os.environ.get('MM_DIR', WS+'/backfill-final/mm-pass/bnb/'); OUT = os.environ.get('OUT', WS+'/backfill-final/selftrade-A/bnb/')
mem = lambda: resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
AF = OUT + f'audit-{D}.json'; aud = json.load(open(AF)); br = aud['baseRow']
raw0 = open(br['file']).read(); assert hashlib.sha256(raw0.encode()).hexdigest() == br['sha256'], 'base row changed since rule A ran'
row = json.loads(raw0)
# ---- adapter venue set (verbatim logic of adapters/bnb.py) ----
PM = '0x28e2ea090877bf75740558f6bfb36a5ffee9e9df'; VAULT = '0x238a358808379702088667322f80ac48bad5e6c4'
HOLD = {PM: PM, '0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b': VAULT, '0xc697d2898e0d09264376196696c51d7abbbaa4a9': VAULT}
SWT = {'0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822', '0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b', '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67', '0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83'}
SINGT = {'0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f', '0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237', '0x3e8aae37f890eb1f9d63dd4d2062f3f0be757848a0f0760e4f3e53dad556e861'}
VEN = set(json.load(gzip.open(MMD + f'cand-{D}.json.gz', 'rt'))['pool42']) | {PM, VAULT}; KIND = {}
for a in row['assets']:
  for p in a['pools']:
    pa = p['pairAddress'].lower()
    if len(pa) == 42: VEN.add(pa)
    if p.get('source') == 'onchain-mm-pass': KIND[pa] = 'mm'
for e in row.get('excludedPools') or []:
  pa = (e.get('pairAddress') or '').lower()
  if len(pa) == 42: VEN.add(pa)
ad = json.load(open(os.path.join(os.path.dirname(br['file']), f'addon-{D}.json')))
for v in ad['venues']: VEN.add(v['venue']); KIND[v['venue']] = 'mm'
VJ = json.load(open(N + f'venues/{D}.json')); MET = json.load(open(N + f'metric/{D}.json'))
VVAULT = {}; VCON = {}
for k, cfg in (VJ.get('venues') or {}).items():
  if isinstance(cfg, dict) and cfg.get('vault'): VVAULT[k] = cfg['vault'].lower(); VEN.add(cfg['vault'].lower()); VCON[cfg['vault'].lower()] = cfg['contract'].lower()
CON2V = {c: v for v, c in VCON.items()}
# ---- venues with >= 1 execution (same execution sources as the adapter; only the venue is kept) ----
EXV = set(); SPM = C.defaultdict(set)   # SPM: singleton pool id -> holder venue(s) of the manager that emitted its Swap
for l in stream_logs(W + f'logs-{D}.json.gz'):
  if l['t'][0] in SWT: EXV.add(l['a'].lower())
for l in stream_logs(W + f'sing-{D}.json.gz', 'item'):
  if l['t'][0] in SINGT and l['a'] in HOLD: EXV.add(HOLD[l['a']]); SPM[l['t'][1].lower()].add(HOLD[l['a']])
for e in MET['executions']: EXV.add(e['pool'])
for e in VJ['executions']:
  if e['venue'] in VVAULT: EXV.add(VVAULT[e['venue']])
for l in stream_logs(MMD + f'mmfills-{D}.json.gz', 'item'): EXV.add(l['venue'])
RPR = {p['pairAddress'].lower(): (p.get('onchainPricing') or '') for x in row['assets'] for p in x['pools']}
for p in ijson.items(gzip.open(W + f'cflow-{D}.json.gz', 'rb'), 'pools.item'):
  p = p.lower()
  if not RPR.get(p, '').startswith('Metric Swap event'): EXV.add(p)
print('venues', len(VEN), 'venues with executions', len(EXV), 'singleton pool ids', len(SPM), 'mem', mem(), flush=True)
# ---- G1 ----
GENT = []; CNT2 = set()   # CNT2: counted (venue, token)
for x in row['assets']:
  tok = x['address'].lower()
  for p in x['pools']:
    pa = p['pairAddress'].lower(); usd = p.get('volume24hUsd') or 0; e = dict(pool=pa, token=tok, usd=usd, dex=p['dexId'])
    if len(pa) == 42:
      v = CON2V.get(pa, pa); e.update(venue=v, inVen=v in VEN, hasExec=v in EXV)
      if usd > 0: CNT2.add((v, tok))
    elif len(pa) == 66:
      m = SPM.get(pa, set()); e.update(venue=','.join(sorted(m)) or None, inVen=bool(m) and all(v in VEN for v in m), hasExec=bool(m) and all(v in EXV for v in m))
      if usd > 0: CNT2.update((v, tok) for v in m)
    GENT.append(e)
GERR, GCOV = G.coverage('bnb', GENT); del GENT
print('guard G1', json.dumps({k: v for k, v in GCOV.items() if k != 'uncoveredList'}), flush=True)
# ---- G2: flagged cell on a counted, validated venue that removes $0 -> BLOCK. BNB venues are multi-stock (venue vaults,
# singletons, MM venues), so "counted" is per (venue, token), as rh.py does for its multi-stock venues. ----
# 2026-12-02 g2-pmid: PoolManager cells are counted per (poolId, token), not (manager, token).
# A flagged (PM, token) cell blocks only if that wallet had drops on a counted poolId for that token and those still removed $0.
# No other guard check and no rule-A counts change.
bad = {k for k, v in aud['poolValidation'].items() if not v.get('match')}
badv = {k.split(':')[0] for k in bad} | {CON2V.get(k.split(':')[0], '') for k in bad}
SWV4 = '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'
PM_COUNTED = C.defaultdict(set)
for x in row['assets']:
  tok = x['address'].lower()
  for p in x['pools']:
    pa = p['pairAddress'].lower()
    if len(pa) == 66 and (p.get('volume24hUsd') or 0) > 0 and PM in SPM.get(pa, set()):
      PM_COUNTED[tok].add(pa)
del SPM
HAD = set()  # (wallet, token) with at least one PM drop on a counted poolId for that token
if PM_COUNTED and any(c['venue'] == PM and c['token'] in PM_COUNTED for c in aud['cells']):
  EXE = set()
  for l in stream_logs(W + f'logs-{D}.json.gz'):
    if l['t'][0] in SWT: EXE.add((l['tx'], l['a'].lower()))
  for l in stream_logs(W + f'sing-{D}.json.gz', 'item'):
    if l['t'][0] in SINGT and l['a'] in HOLD: EXE.add((l['tx'], HOLD[l['a']]))
  for e in MET['executions']: EXE.add((e['tx'], e['pool']))
  for e in VJ['executions']:
    if e['venue'] in VVAULT: EXE.add((e['tx'], VVAULT[e['venue']]))
  for l in stream_logs(MMD + f'mmfills-{D}.json.gz', 'item'): EXE.add((l['tx'], l['venue']))
  for p in ijson.items(gzip.open(W + f'cflow-{D}.json.gz', 'rb'), 'pools.item'):
    p = p.lower()
    if not RPR.get(p, '').startswith('Metric Swap event'): EXE.add(('*', p))
  TOKS = {a['address'].lower() for a in row['assets']}
  LG = ST.Legs(VEN, KIND, EXE)
  net, blk = net_groups(tr_logs(W + f'tr-{D}.json.gz', TOKS))
  TS = json.load(open(N + f'hv6/{D}.ts.json')); TB, TT = TS
  def bts(b):
    i = max(0, min(len(TB) - 2, bisect.bisect_right(TB, b) - 1)); return TT[i] + (TT[i + 1] - TT[i]) * (b - TB[i]) / max(1, TB[i + 1] - TB[i])
  for (tx, tok), c in net.items(): LG.from_net(tx, tok, bts(blk[tx]), dict(c))
  del net; LG.EX = None; del EXE
  _flagged, drops = ST.evaluate(LG); del _flagged, LG
  NEED = set().union(*PM_COUNTED.values())
  V4TX = C.defaultdict(set)
  for l in stream_logs(W + f'sing-{D}.json.gz', 'item'):
    if l['a'].lower() == PM and l['t'][0] == SWV4 and l['t'][1] in NEED:
      V4TX[l['tx']].add(l['t'][1])
  for (w, tok, v, tx, sh) in drops:
    if v != PM: continue
    if any(pid in PM_COUNTED.get(tok, ()) for pid in V4TX.get(tx, ())):
      HAD.add((w, tok))
  del drops, V4TX
  print('guard G2 PM cells with a drop on a counted poolId', len(HAD), 'counted pids', sum(len(v) for v in PM_COUNTED.values()), 'mem', mem(), flush=True)
cc = []
for c in aud['cells']:
  if c['venue'] == PM:
    if (c['wallet'], c['token']) in HAD: cc.append(c)
  elif (c['venue'], c['token']) in CNT2:
    cc.append(c)
G2E, G2R = G.cells(aud['cells'], cc, {c['venue'] for c in cc}, badv)
G2R['cellsOnUncountedVenueToken'] = len(aud['cells']) - len(cc)
if aud.get('mmFillValidation', {}).get('mismatches'): G2E.append('G2 MM fills do not reproduce row')
# ---- G3: the adapter's own classification of every unique drop valued at $0 ----
R = C.Counter(); top = []
for k, n in (aud.get('zeroUsdByReason') or {}).items():
  v, t, r = k.split('|', 2); R[r] += n; top.append(dict(reason=r, venue=v, token=t, drops=n))
G3R = dict(zeroUsdDrops=sum(R.values()), byReason=dict(R.most_common()), top=sorted(top, key=lambda d: -d['drops'])[:20],
           unexplained=aud.get('zeroUsdUnexplained'), source='audit.zeroUsdByReason (adapters/bnb.py)')
G4W, G4R = G.drift('bnb', row)
GW = G4W + ([f"G3 {aud['zeroUsdUnexplained']} unexplained zero-USD drops"] if aud.get('zeroUsdUnexplained') else [])
GB = GERR + G2E
g = G.finalize('bnb', GB, GW, dict(coverage=GCOV, cells=G2R, zeroUsd=G3R, drift=G4R, runner='guard/bnb_guard.py (post-adapter, 2026-11-16)'))
print('guard', g['status'], 'blocking', GB, 'warnings', GW, 'mem', mem(), flush=True)
if WRITE:
  aud['ruleAGuard'] = g; tmp = AF + '.tmp'; json.dump(aud, open(tmp, 'w'), indent=1); os.replace(tmp, AF); print('wrote ruleAGuard to', AF)
sys.exit(0 if not GB else 4)
