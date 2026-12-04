# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""Rule-A hardening guards.

Purpose: rule A must never be silently skipped. These checks do NOT change the rule, its params, or any removed USD;
they only decide whether an adapter run may write its .ok (BLOCK) and add a 'ruleAGuard' block to the audit file
(the row itself is untouched, so landed bytes stay identical).

  G1 coverage   every pool counted in the row (volume24hUsd > 0) must be visible to rule A: it resolves to a venue that is
                in the adapter's venue set AND that venue has >= 1 execution that day. Uncovered counted USD -> BLOCK
                unless the (chain, pool) is in guard/allow.json with a reason + approval.
  G2 cells      a flagged cell on a counted, validated venue that removes $0 -> BLOCK (legs and valuation disagree).
  G3 zero-USD   drops valued at $0 are classified by reason; unexplained ones are reported (WARN).
  G4 drift      desk pricing-code sha256s and the row's (dex family, pricing method) set are compared with the reviewed
                baseline guard/baseline-<chain>.json -> WARN on any change ("re-review the adapter").
Read-only. No RPC.
"""
import json, os, hashlib, re, collections as C
GD = os.path.dirname(os.path.abspath(__file__))
# Desk pricing code whose sha256 is pinned per chain (G4 drift check). Paths come from
# RULEA_PRICING_CODE_<CHAIN> (colon-separated) so the private layout is not published.
CODE = {c: [p for p in os.environ.get(f'RULEA_PRICING_CODE_{c.upper()}', '').split(':') if p]
        for c in ('base', 'robinhood', 'bnb', 'solana')}

def _sha(p):
  try: return hashlib.sha256(open(p, 'rb').read()).hexdigest()
  except OSError: return None

def method_of(p):
  m = p.get('volumeMethod') or p.get('onchainPricing') or p.get('pricing') or ''
  return re.sub(r'\s+', ' ', m)[:48]

def family(dex):
  d = dex.split(':')[0].lower()
  return 'addr' if re.fullmatch(r'0x[0-9a-f]{6,}', d) else d

def load_allow(chain):
  f = os.path.join(GD, 'allow.json')
  if not os.path.exists(f): return {}
  return {e['pool'].lower(): e for e in json.load(open(f)).get(chain, []) if e.get('approvedBy') and e.get('reason')}

def coverage(chain, entries, allow=None):
  """entries: iterable of dict(pool, token, usd, dex, venue, inVen, hasExec). Only counted pools (usd > 0) matter."""
  allow = load_allow(chain) if allow is None else allow
  unc = []; ok = 0; usd_ok = 0.0
  for e in entries:
    if not e['usd'] or e['usd'] <= 0: continue
    why = None
    if not e.get('venue'): why = 'no venue mapping in adapter'
    elif not e.get('inVen'): why = 'venue not in adapter venue set'
    elif not e.get('hasExec'): why = 'venue has no execution in adapter execution set'
    if why is None: ok += 1; usd_ok += e['usd']; continue
    unc.append(dict(pool=e['pool'], token=e['token'], dex=e['dex'], usd=round(e['usd'], 2), venue=e.get('venue'), why=why,
                    allowed=e['pool'].lower() in allow))
  blk = [u for u in unc if not u['allowed']]
  rep = dict(countedPoolsCovered=ok, countedUsdCovered=round(usd_ok, 2), uncovered=len(unc),
             uncoveredUsd=round(sum(u['usd'] for u in unc), 2), uncoveredBlocking=len(blk),
             uncoveredBlockingUsd=round(sum(u['usd'] for u in blk), 2),
             uncoveredList=sorted(unc, key=lambda u: -u['usd'])[:200])
  byd = C.defaultdict(float)
  for u in unc: byd[family(u['dex'])] += u['usd']
  rep['uncoveredByDex'] = {k: round(v, 2) for k, v in sorted(byd.items(), key=lambda x: -x[1])}
  err = [f"G1 rule A cannot see {len(blk)} counted pools (${rep['uncoveredBlockingUsd']:,.2f}): " +
         ', '.join(f"{k} ${v:,.2f}" for k, v in list(rep['uncoveredByDex'].items())[:6])] if blk else []
  return err, rep

def cells(flagged, audit_cells, counted_venues, bad):
  """G2: flagged cell on a counted + validated venue with removedUsd == 0 -> BLOCK."""
  z = [c for c in audit_cells if c['venue'] in counted_venues and c['venue'] not in bad and not c.get('removedUsd')]
  rep = dict(flaggedCells=len(flagged), zeroRemovalCellsOnCountedVenues=len(z),
             zeroRemovalCells=[dict(wallet=c['wallet'], token=c['token'], venue=c['venue']) for c in z[:50]])
  return ([f'G2 {len(z)} flagged cells on counted, validated venues removed $0'] if z else []), rep

def zero_usd(drops, usd_of, reason_of):
  """G3: classify every unique (wallet, token, venue, tx) drop valued at $0. reason_of(tx,v,tok)->str."""
  seen = set(); R = C.Counter(); V = C.Counter()
  for w, tok, v, tx, sh in drops:
    if (w, tok, v, tx) in seen: continue
    seen.add((w, tok, v, tx))
    if not usd_of(tx, v, tok):
      r = reason_of(tx, v, tok); R[r] += 1; V[(r, v, tok)] += 1
  return dict(zeroUsdDrops=sum(R.values()), byReason=dict(R.most_common()),
              top=[dict(reason=r, venue=v, token=t, drops=n) for (r, v, t), n in V.most_common(20)])

def fingerprint(chain, row):
  meth = sorted({f"{family(p['dexId'])} | {method_of(p)}" for a in row['assets'] for p in a['pools'] if (p.get('volume24hUsd') or 0) > 0})
  return dict(code={p: _sha(p) for p in CODE.get(chain, [])}, methods=meth)

def drift(chain, row):
  fp = fingerprint(chain, row); f = os.path.join(GD, f'baseline-{chain}.json'); warn = []
  if not os.path.exists(f): return [f'G4 no reviewed baseline {f}'], dict(fingerprint=fp, baseline=None)
  b = json.load(open(f))
  for p, h in fp['code'].items():
    if b['code'].get(p) != h: warn.append(f'G4 desk code changed since rule-A review {b.get("reviewed")}: {p}')
  new = sorted(set(fp['methods']) - set(b['methods']))
  if new: warn.append(f'G4 new pricing method(s) in row since review: {new[:5]}')
  return warn, dict(baseline=f, reviewed=b.get('reviewed'), newMethods=new, codeChanged=[p for p, h in fp['code'].items() if b['code'].get(p) != h])

def write_baseline(chain, row, reviewed, note=''):
  fp = fingerprint(chain, row); fp.update(reviewed=reviewed, note=note, chain=chain)
  json.dump(fp, open(os.path.join(GD, f'baseline-{chain}.json'), 'w'), indent=1); return fp

def finalize(chain, blocking, warnings, parts):
  return dict(version=1, chain=chain, status='block' if blocking else 'pass', blocking=blocking, warnings=warnings, **parts)
