# Stocks on the Blockchain

**A data desk for tokenized-equity trading across four blockchains.**
Live site: **[stocksontheblockchain.com](https://stocksontheblockchain.com)**

![Home page: total daily tokenized-stock volume and the chain volume table](docs/img/home.png)

Tokenized stocks are now traded on decentralized exchanges on several chains, issued by many different companies, under different wrappers. There was no single place to see how much of that trading is real, where it happens, and which names drive it. Stocks on the Blockchain answers those questions with one consistent, auditable number per chain per day.

## What the desk covers

| | |
| --- | --- |
| **Chains** | Base, BNB Chain, Robinhood Chain, Solana |
| **Issuers** | 15+, including Coinbase, Robinhood, bStocks, Ondo, xStocks / Backed, PreStocks, Backpack Securities, Tessera, Centrifuge, ST0x, Colb, Paimon and Four.meme |
| **Lanes** | Public equity, ETF / index, and pre-IPO (private-company) tokens, kept separate |
| **Scale** | About **$12B+** in on-chain volume over the trailing 30 days (as of November 2026) |
| **Cadence** | One row per chain per trading day, using America/New_York (ET) calendar days |

**A finding from the data:** single-stock tokens account for about **75%** of November 2026 volume. ETFs and pre-IPO tokens make up the rest.

For each chain the site shows daily volume over selectable ranges, a per-chain breakdown by lane, per-asset cards and pages (volume, liquidity, pools, provenance), and a CSV export.

![Base chain page: daily volume, issuer filters and per-asset cards](docs/img/chain-base.png)

## Methodology

The goal is a volume number that holds up under scrutiny, not the biggest number available.

1. **Direct on-chain indexing.** Daily volume is indexed from on-chain data: every swap event in every tracked pool, plus market-maker / RFQ fills, read from each chain's RPC. Each swap is valued from its own legs (stablecoin side first, then the native asset at an hourly on-chain price, then the stock at an on-chain VWAP).
2. **ET trading-day cadence.** Each row is one Eastern-time calendar day, resolved to the exact first and last block of that day, and computed after the day closes.
3. **50x wash filter.** A pool whose daily volume exceeds 50 times its liquidity at the end-of-day block is treated as wash trading and not counted. Liquidity is computed exactly at that block; pools whose liquidity can't be computed exactly are excluded rather than estimated.
4. **$0-liquidity drop.** Pools with no real liquidity are dropped, along with known wash pairs.
5. **Market-maker self-trade removal ("rule A").** A wallet's trades with a venue are removed when it is not a liquidity provider, made at least 10 buys and 10 sells with that venue, ended the day flat (within 5%), and at least half of its trades form matched buy/sell pairs of equal size within 15 minutes. Removed dollars are the exact counted value of those executions. Each flagged trade is removed once, by transaction hash. The rule and its parameters are **identical on all four chains**, and any change has to be applied to every chain at once.
6. **Validators and a landing gate.** Before a day reaches the site, it must pass per-chain validators, coverage guards that ensure rule A could see every counted pool, a landing gate that checks file hashes, totals and rule parameters, and a day-over-day check (moves beyond ±60% are held for a manual look). Landing is append-only, and already-published days don't change silently.
7. **Cross-checks.** Totals are compared against independent sources (DEX aggregators and market-data APIs) to catch indexing gaps before a day lands.
8. **On-chain numbers are the source of record.** When an exact on-chain count for a day is still being processed, the site may show an interim aggregator figure for that day; it is replaced by the on-chain number once that day passes the landing gate.

## Architecture

```mermaid
flowchart LR
  subgraph Chains
    B[Base RPC]
    N[BNB Chain RPC]
    R[Robinhood Chain RPC]
    S[Solana RPC]
  end
  B & N & R & S --> A[Per-chain adapters<br/>swap logs, MM fills,<br/>ET-day block ranges]
  A --> C[Classify and value<br/>lanes, issuers, pricing,<br/>50x wash filter, $0-liq drop]
  C --> RA[Rule A<br/>self-trade removal]
  RA --> V[Validators and<br/>rule-A guards]
  V --> G[Landing gate<br/>hashes, totals, ±60% d/d]
  G --> J[(JSON snapshots<br/>in git, append-only)]
  J --> W[Next.js site on Vercel<br/>stocksontheblockchain.com]
```

Each night, per-chain jobs build the closed ET day, stage it with a hash, and land it into versioned JSON snapshots only after every check passes. The site reads those snapshots, so every number on it traces back to a committed, hash-checked file.

## Tech stack

- **Site:** Next.js (App Router), React, TypeScript, Tailwind CSS, hand-built SVG charts, deployed on Vercel
- **Pipeline:** Python for chain indexing, valuation, self-trade removal, validators and the landing gate; TypeScript for snapshot landing
- **Data:** public chain RPCs, versioned JSON snapshots in git
- **Testing:** Vitest for site logic; validator and guard checks on every staged day
- **Workflow:** AI-assisted development, with all data audited by explicit checks before it lands

## What's in this repository

This is a **curated excerpt** of a private codebase, chosen to show how the desk works. It is not the full application and does not build or run on its own. Keys, private endpoints and internal paths were removed; configuration comes from environment variables (see [`.env.example`](.env.example)).

| Path | What it shows |
| --- | --- |
| [`pipeline/adapters/robinhood_recount.py`](pipeline/adapters/robinhood_recount.py) | A chain adapter: rebuilds one ET day on Robinhood Chain from raw swap logs across Uniswap v2/v3/v4-style pools, values each swap, and applies the 50x end-block liquidity wash rule |
| [`pipeline/rule_a/selftrade.py`](pipeline/rule_a/selftrade.py) | The chain-neutral market-maker self-trade rule (rule A) and its exact-dollar removal |
| [`pipeline/rule_a/ruleA_guard.py`](pipeline/rule_a/ruleA_guard.py) | Guards that block a day if rule A could not see every counted pool, or if pricing code drifted since review |
| [`pipeline/gate/landing_gate.py`](pipeline/gate/landing_gate.py) | The landing gate: a read-only check that a staged day is complete and consistent before it can be published |
| [`site/components/daily-volume-chart.tsx`](site/components/daily-volume-chart.tsx) | The daily volume chart on the home and chain pages |
| [`site/components/chain-volume-card.tsx`](site/components/chain-volume-card.tsx) | The home-page chain volume table with lane splits and coverage hints |
| [`site/lib/chart-curve.ts`](site/lib/chart-curve.ts) | Monotone curve math behind the charts |
| [`site/lib/counted-volume-cards.ts`](site/lib/counted-volume-cards.ts) | How landed rows become per-asset cards, with excluded and wash symbols kept out |
| [`site/lib/snapshot-land.ts`](site/lib/snapshot-land.ts) | Append-only rules for landing snapshot data: published days can't change silently |
| [`sample-data/`](sample-data/) | A trimmed excerpt of three landed Robinhood Chain days (Nov 25–27, 2026) |

## Roadmap

- **Perpetuals tracker** for tokenized-equity perps (in development)
- **Lending tracker** for tokenized equities used as collateral (in development)
- Holder and supply tracking across all four chains

## About

Built and maintained by Clifford (Cliff) Weybrecht ([LinkedIn](https://www.linkedin.com/in/cliff-weybrecht-finance/)) as an independent research project (September 2026 to present).

© 2026 Clifford Weybrecht. All rights reserved; no license is granted for reuse of this code or data.
