#!/usr/bin/env python3
# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""Landing gate for rule-A rows (rule-A hardening, adopted 2026-11-11). Read-only, 0 RPC.
usage: landing_gate.py CHAIN DAY      CHAIN in base|robinhood|bnb|solana (solana: 2026-11-17, same checks; base row = nightly-final/solana/DAY.json)
Prints one JSON line {ok, landFile, combined24hUsd, sha256, checks, failed}. Exit 0 only when the day's rule-A row is
complete and consistent, so a lander that calls this can never land the plain nightly row (rule A skipped) by accident.
Days on/after GUARD_FROM (env, default 2026-11-12) also need audit.ruleAGuard.status == 'pass'."""
import json, sys, os, hashlib
sys.path.insert(0, WS+'/selftrade'); import selftrade as ST
CH, D = sys.argv[1], sys.argv[2]
SA = os.environ.get('SA', WS+'/backfill-final/selftrade-A/'); MP = os.environ.get('MP', WS+'/backfill-final/mm-pass/')
NF = os.environ.get('NF', WS+'/nightly-final/'); GUARD_FROM = os.environ.get('GUARD_FROM', '2026-11-12')
sha = lambda p: hashlib.sha256(open(p, 'rb').read()).hexdigest()
chk = []; ctx = {}
def c(name, cond, detail=''):
  chk.append(dict(check=name, ok=bool(cond), detail=detail)); return bool(cond)
row_f, ok_f, aud_f = f'{SA}{CH}/{D}.json', f'{SA}{CH}/{D}.ok', f'{SA}{CH}/audit-{D}.json'
try:
  if c('rule-A row, .ok and audit exist', all(os.path.exists(p) for p in (row_f, ok_f, aud_f)), f'{SA}{CH}/'):
    row = json.load(open(row_f)); aud = json.load(open(aud_f)); okl = open(ok_f).read().split()
    h = sha(row_f); ctx.update(sha256=h, combined24hUsd=row['combined24hUsd'])
    c('.ok sha == row sha', okl[0] == h); c('.ok total == row combined', abs(float(okl[1]) - row['combined24hUsd']) < 0.005)
    c('.ok says validators=pass', 'validators=pass' in okl); c('row date', row.get('date') == D)
    st = (row.get('onchainRecount') or {}).get('selfTradeRule') or {}
    c('row carries selfTradeRule with PARAMS_A + RULE_TEXT', st.get('params') == ST.PARAMS_A and st.get('rule') == ST.RULE_TEXT)
    c('audit params + rule == PARAMS_A + RULE_TEXT', aud.get('params') == ST.PARAMS_A and aud.get('rule') == ST.RULE_TEXT)
    br = aud.get('baseRow') or {}
    c('audit base row still on disk, unchanged since rule A ran', br.get('file') and os.path.exists(br['file']) and sha(br['file']) == br.get('sha256'), br.get('file'))
    n = len(aud.get('removedByVenueToken') or []) or 1
    c('combined == base - removed', abs(br.get('combined24hUsd', 0) - aud.get('removedUsdTotal', 0) - row['combined24hUsd']) <= 0.01 * n,
      f"{br.get('combined24hUsd')} - {aud.get('removedUsdTotal')}")
    if CH == 'robinhood':
      nf = f'{NF}robinhood/{D}.json'
      c('RH base row is the published nightly row', os.path.realpath(br.get('file', '')) == os.path.realpath(nf) or (os.path.exists(nf) and sha(nf) == br.get('sha256')), nf)
      nok = f'{NF}robinhood/{D}.ok'
      c('nightly-final .ok matches nightly row', os.path.exists(nok) and open(nok).read().split()[0] == sha(nf), nok)
    if CH in ('base', 'bnb'):
      mr, mo = f'{MP}{CH}/{D}.json', f'{MP}{CH}/{D}.ok'
      c('MM-pass row is the rule-A base row', os.path.realpath(br.get('file', '')) == os.path.realpath(mr), mr)
      c('MM-pass .ok matches MM row', os.path.exists(mo) and open(mo).read().split()[0] == sha(mr))
      c(f'nightly-final/{CH}/{D}.ok exists', os.path.exists(f'{NF}{CH}/{D}.ok'))
    g = aud.get('ruleAGuard')
    if D >= GUARD_FROM: c('ruleAGuard present and pass', g is not None and g.get('status') == 'pass', (g or {}).get('blocking'))
    else: c('ruleAGuard pass or pre-guard day', g is None or g.get('status') == 'pass', 'pre-guard' if g is None else g.get('blocking'))
except Exception as e:
  c('gate ran without error', False, repr(e)[:300])
failed = [x['check'] for x in chk if not x['ok']]
print(json.dumps(dict(chain=CH, day=D, ok=not failed, landFile=row_f if not failed else None, failed=failed, checks=chk, **ctx)))
sys.exit(0 if not failed else 1)
