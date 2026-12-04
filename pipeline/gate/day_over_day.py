#!/usr/bin/env python3
"""Day-over-day check (reference implementation of the landing rule).

A new daily row may land only if its combined volume is within +/-60% of the previous
day's landed row for the same chain. A larger move is not rejected outright: it is held
until the cause is explained (a real market event, not a counting gap) and signed off.

usage: day_over_day.py SNAPSHOT.json [--limit 0.60] [--last N]
  SNAPSHOT.json is a chain snapshot file: {"records": [{"date": "YYYY-MM-DD", "combined24hUsd": ...}, ...]}
Exit 0 when every checked day is inside the limit, 1 when any day needs review.
"""
import argparse, json, sys

ap = argparse.ArgumentParser()
ap.add_argument('snapshot'); ap.add_argument('--limit', type=float, default=0.60); ap.add_argument('--last', type=int, default=0)
a = ap.parse_args()
rows = sorted(json.load(open(a.snapshot))['records'], key=lambda r: r['date'])
pairs = list(zip(rows, rows[1:]))
if a.last: pairs = pairs[-a.last:]
held = []
for prev, cur in pairs:
    p, c = prev.get('combined24hUsd'), cur.get('combined24hUsd')
    if not p or c is None:
        held.append((cur['date'], None, 'previous day missing or zero')); continue
    chg = c / p - 1
    if abs(chg) > a.limit: held.append((cur['date'], chg, f'{p:,.0f} -> {c:,.0f}'))
for d, chg, note in held:
    print(f'HOLD {d}: ' + ('n/a' if chg is None else f'{chg:+.1%}') + f' ({note})')
print(f'{len(pairs)} day(s) checked, {len(held)} held for review (limit +/-{a.limit:.0%})')
sys.exit(1 if held else 0)
