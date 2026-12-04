#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""Solana rule-A guard runner (added 2026-11-17; same G1-G4 as base.py/rh.py/bnb_guard.py, no change to the
rule, params, removed USD or row). usage: solana_guard.py DAY [--write]
Runs after adapters/solana.py has written selftrade-A/solana/{DAY.json, audit-DAY.json, DAY.ok}. Read-only on every input, no RPC.
Rebuilds the adapter's venue set (VEN) and the venues with >= 1 execution exactly as adapters/solana.py does (same files, same rules:
generic vault pairs da*db<0, the Scorch EHcege multi-vault rule, v2 Scorch multi-vault legs, JupiterZ fills), then:
G1 coverage (every counted row pool -> its rule-A venue: pairAddress for vault pools, the JupiterZ row for jupiterz), G2 on the audit's
flagged cells, G3 from the adapter's dropsWithoutCountedUsd, G4 drift vs guard/baseline-solana.json.
--write adds audit['ruleAGuard'] (the row file and its .ok are untouched, so landed bytes stay identical)."""
import json, gzip, sys, os, glob, pickle, hashlib, resource, orjson
sys.path.insert(0, WS+'/selftrade'); sys.path.insert(0, WS+'/sol-recount/onchain'); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build as B; import ruleA_guard as G
D = sys.argv[1]; WRITE = '--write' in sys.argv; R = WS+'/sol-recount/onchain'
OUT = os.environ.get('OUT', WS+'/backfill-final/selftrade-A/solana/'); RAW = os.environ.get('RAW', f'{R}/raw/{D}')
MAXMB = int(os.environ.get('MAXMB', '1900')); mem = lambda: resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
def guard(w):
  if mem() > MAXMB: sys.exit(f'ABORT memory {mem()} MB > {MAXMB} at {w} (audit not touched)')
AF = OUT + f'audit-{D}.json'; aud = json.load(open(AF)); br = aud['baseRow']
raw0 = open(br['file']).read(); assert hashlib.sha256(raw0.encode()).hexdigest() == br['sha256'], 'base row changed since rule A ran'
row = json.loads(raw0); REP = json.load(open(f'{R}/v2/{D}.report.json')); W = json.load(open(f'{R}/work/{D}.pools.json'))
NT, _nm, _pools, _agg, _lastp, ALLV, _progc = pickle.load(open(f'{R}/work/{D}.agg.pkl', 'rb')); del _pools, _agg, _lastp, _progc, _nm
JZ = json.load(open(f'{R}/v2/work/jz_{D}.json')); SM = json.load(open(f'{R}/v2/work/{D}.scorchml.json'))
MO = 'EHcege7dok1iYs7SxL2XzDPvhg6XzMVcx2V5SkMUurJP'; TOKS = {a['address'] for a in row['assets']}
# ---- adapter venue set (verbatim logic of adapters/solana.py) ----
RP = {}; JZPA = {}
for a in row['assets']:
  for p in a['pools']:
    if p['dexId'] == 'jupiterz': JZPA[a['address']] = p['pairAddress']
    else: RP[p['pairAddress']] = (a['address'], p['volume24hUsd'])
DUPX = {'|'.join(e['vaults']) for e in REP['excludedPools'] if e.get('rule') == 'duplicate-pairing' and e.get('vaults')}
CK = {vk: v['pairAddress'] for vk, v in W.items() if v['pairAddress'] in RP and vk not in DUPX and v['prog'] in B.DEX and v['prog'] not in B.NOTED}
VA = {}
for vk, v in W.items():
  vid = v['pairAddress'] or 'vk:' + vk
  for x in vk.split('|'):
    if not x.startswith('SOL:') and (x not in VA or vk in CK): VA[x] = vid
VEN = set(VA.values()) | set(JZPA.values()) | {MO}
GEN = {}; MOK = set()
for vk, pa in CK.items():
  k = tuple(vk.split('|'))
  if pa == MO: MOK.add(k); continue
  for x in k: GEN.setdefault(x, []).append(k)
SMT = {}
for g in SM['legs']: SMT.setdefault(g['sig'], set()).add(g['stock'])
del W, ALLV, REP
# ---- venues with >= 1 execution (same execution rules as adapters/solana.py executions(); only the venue is kept) ----
EXV = set(); n = 0
for fn in sorted(glob.glob(f'{RAW}/*.jsonl.gz')):
  with gzip.open(fn, 'rb') as f:
    for line in f:
      x = orjson.loads(line); b = x['b']; n += 1
      d = {acct: (int(post) - int(pre)) for acct, o, m, pre, post, dec, prog in b}
      for o, v in x['l'].items(): d['SOL:' + o] = v[1] - v[0]
      done = set(); mo = [(acct, d[acct]) for acct, o, m, pre, post, dec, prog in b if o == MO and int(post) != int(pre)]
      for acct, o, m, pre, post, dec, prog in b:
        for kk in GEN.get(acct, ()):
          if kk in done: continue
          done.add(kk)
          if d.get(kk[0], 0) * d.get(kk[1], 0) < 0: EXV.add(CK['|'.join(kk)])
      if len(mo) == 2 and mo[0][1] * mo[1][1] < 0 and tuple(sorted((mo[0][0], mo[1][0]))) in MOK: EXV.add(MO)
      if x['s'] in SMT and SMT[x['s']] & TOKS: EXV.add(MO)
  guard('main')
for f in JZ['fills']:
  if f['stock'] in JZPA: EXV.add(JZPA[f['stock']])  # every fill counts as an execution, including taker-less
print('main txs', n, 'venues', len(VEN), 'venues with executions', len(EXV), 'mem', mem(), flush=True)
# ---- G1 ----
CKV = set(CK.values()); JZV = set(JZPA.values()); GENT = []; CNT = set()
for a in row['assets']:
  for p in a['pools']:
    pa = p['pairAddress']; usd = p.get('volume24hUsd') or 0
    v = pa if ((p['dexId'] == 'jupiterz' and pa in JZV) or (p['dexId'] != 'jupiterz' and pa in CKV)) else None
    GENT.append(dict(pool=pa, token=a['address'], usd=usd, dex=p['dexId'], venue=v, inVen=v in VEN, hasExec=v in EXV))
    if usd > 0: CNT.add(pa)
# allow.json entries for solana are day-scoped: an entry applies only when its 'day' == DAY (2026-11-17)
ALLOW = {k: e for k, e in G.load_allow('solana').items() if e.get('day') == D}
GERR, GCOV = G.coverage('solana', GENT, ALLOW); GCOV['allowEntriesUsed'] = sorted(ALLOW); del GENT
print('guard G1', json.dumps({k: v for k, v in GCOV.items() if k != 'uncoveredList'}), flush=True)
# ---- G2 ----
bad = {k for k, v in (aud.get('venueValidation') or {}).items() if not v.get('match')}
cc = [c for c in aud['cells'] if c['venue'] in CNT]
G2E, G2R = G.cells(aud['cells'], cc, CNT, bad); G2R['cellsOnUncountedVenue'] = len(aud['cells']) - len(cc)
# ---- G3 ----
z = aud.get('dropsWithoutCountedUsd') or 0
G3R = dict(zeroUsdDrops=z, source='audit.dropsWithoutCountedUsd (adapters/solana.py)')
G4W, G4R = G.drift('solana', row)
GW = G4W + ([f'G3 {z} drops without counted USD'] if z else []); GB = GERR + G2E
g = G.finalize('solana', GB, GW, dict(coverage=GCOV, cells=G2R, zeroUsd=G3R, drift=G4R, runner='guard/solana_guard.py (post-adapter, 2026-11-17)'))
print('guard', g['status'], 'blocking', GB, 'warnings', GW, 'mem', mem(), flush=True)
if WRITE:
  aud['ruleAGuard'] = g; tmp = AF + '.tmp'; json.dump(aud, open(tmp, 'w'), indent=1); os.replace(tmp, AF); print('wrote ruleAGuard to', AF)
sys.exit(0 if not GB else 4)
