# Intraday pre-fetch (Base): design note

**Status: replay-proof phase. This is not wired into the live nightly run.** It is being validated by replaying past days and comparing the result to the landed rows.

## Why

The nightly close reads a full ET day of logs from free public RPCs. Pre-fetching raw logs through the day is meant to shorten the post-close step without changing any number: every price, VWAP, market-maker pass and rule-A removal is still computed after close, on the merged raw set, by the same code as today.

## Design

- `prefetch.py DAY ROUND --to N|finalized [--lag 300]`: one intraday round [x, to]. x = previous round end + 1 (first: A from the
  nightly's own `blocks.first_at_or_after`). Refuses unless `to <= min(finalized over all 3 endpoints) - lag` (publicnode's finalized
  lags base.org's; the lowest wins). Streams = exactly the nightly's eth_getLogs filters, keyed (address, canonical topic filter):
  TR (tr.py), PMSW (singscan.py), PCS+BAL (extra.py), INIT (discover_v2.py, OS..B), P42 (fetchpools.py; pools classified so far),
  FAM (propamm_discover_v2.py famlogs; stock-flow contracts so far), VEN (propamm_v2.py; known + family-code venues).
  New streams are back-filled from A (INIT: OS), so each stream is contiguous. Raw node log objects -> store/DAY/seg/*.jsonl.gz;
  manifest.json = ranges, boundary headers (hash, parentHash, ts), fetch times, endpoints, call/error counts per round. Raw logs only:
  no decoding into prices; every day-level price (VWAPs, stable px, MM pass, rule A) is computed after close on the merged set.
- `merge.py DAY` (after close): blocks.day_range (same resolver as tr.py) -> A must equal the provisional A; rounds must tile [A, C];
  re-reads boundary headers: stored hash == canonical at every round's first/last block and parentHash(first of i+1) == hash(last of i);
  mismatch -> the round's segments are refetched whole (old files moved to seg/invalid), never patched. Tail [C+1, B] fetched for
  every stream. Per-stream coverage proof == [start, B] (0 gaps / 0 overlaps), (txHash, logIndex) dedupe, boundary-block logs must
  carry the canonical blockHash, per-family raw-set count + sha256(sorted keys). Marks store merged/verified.
- A small import hook (not included here; only when BPF_STORE is set via PYTHONPATH): wraps urllib.request.urlopen; for allow-listed pipeline
  scripts it answers eth_getLogs from the verified store for covered blocks and forwards only uncovered sub-ranges to the endpoint
  the script chose. Everything else (eth_call, receipts, end-block reads, v4_fullrange, endliq, mm pass) passes through untouched.
- Heavy steps run under a shared lock with a hard memory cap and a free-disk floor, so they never compete with the nightly or other jobs on the same machine.
- `replay/`: a shadow-root replay harness that runs the nightly's own stage scripts through the hook and compares the staged rows byte for byte (not included in this excerpt).