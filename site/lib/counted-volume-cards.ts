// Curated excerpt from the private Stocks on the Blockchain site (stocksontheblockchain.com).
// Imports point at modules that are not included here, so this file does not build on its own.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { bnbIssuerPresentation } from "./bnb-desk-volume";
import { BNB_MARKETS_SOURCE_LABEL } from "./bnb-markets";
import { baseIssuerPresentation } from "./base-desk-volume";
import { BASE_MARKETS_SOURCE_LABEL } from "./base-markets";
import { equityCardRangeAddressKey } from "./equity-card-range-volume";
import { asNonNegativeNumber } from "./numbers";
import { ROBINHOOD_MARKETS_SOURCE_LABEL } from "./robinhood-markets";
import { SOLANA_SOURCE_LABEL } from "./trust";
import {
  BASE_CHAIN_ID,
  BNB_CHAIN_ID,
  ROBINHOOD_CHAIN_ID,
  SOLANA_CHAIN_ID,
  type AssetPoolMark,
  type AssetSummary,
  type InstrumentKind,
  type SourceKind,
} from "./types";
import { easternDayKey } from "./volume-snapshots";

/**
 * Symbols the nightly writers already keep out of counted volume.
 * pPOLY and United Stables (U) are wash. wtSGOV and wtIAU are ST0x
 * treasury and gold products, not equities. A row that still names one
 * of them is not turned into a card.
 * 50x wash prints and $0-liquidity pools are already omitted from
 * `volume24hUsd` on the nightly row. This layer does not re-sum pools.
 */
const EXCLUDED_SYMBOLS = new Set(["ppoly", "u", "wtsgov", "wtiau"]);

export interface CountedAsset {
  address: string;
  symbol: string;
  issuer: string | null;
  instrumentKind: InstrumentKind;
  /** Counted 24h volume on the latest closed per-asset day. Positive. */
  volume24hUsd: number;
  displayedLiquidityUsd: number | null;
  pools: AssetPoolMark[];
  date: string;
}

export interface VolumeLanes {
  assets: AssetSummary[];
  etfAssets: AssetSummary[];
  privateAssets: AssetSummary[];
}

const COUNTED_VOLUME_NOTE =
  "24h volume is this token's figure on the last closed desk snapshot. A live pool read did not return one.";

function chainIdentity(chainId: string): {
  chainId: string;
  sourceId: SourceKind;
  sourceLabel: string;
  issuerLabel: (raw: string | null) => string | null;
} | null {
  switch (chainId) {
    case BASE_CHAIN_ID:
      return {
        chainId,
        sourceId: "base",
        sourceLabel: BASE_MARKETS_SOURCE_LABEL,
        issuerLabel: (raw) => (raw ? baseIssuerPresentation(raw).label : null),
      };
    case BNB_CHAIN_ID:
      return {
        chainId,
        sourceId: "bnb",
        sourceLabel: BNB_MARKETS_SOURCE_LABEL,
        issuerLabel: (raw) => (raw ? bnbIssuerPresentation(raw).label : null),
      };
    case ROBINHOOD_CHAIN_ID:
      return {
        chainId,
        sourceId: "robinhood",
        sourceLabel: ROBINHOOD_MARKETS_SOURCE_LABEL,
        issuerLabel: (raw) => {
          if (!raw) return null;
          if (raw.trim().toLowerCase() === "rhj") return "RHJ";
          return raw.trim();
        },
      };
    case SOLANA_CHAIN_ID:
      return {
        chainId,
        sourceId: "solana",
        sourceLabel: SOLANA_SOURCE_LABEL,
        issuerLabel: (raw) => (raw ? raw.trim() : null),
      };
    default:
      return null;
  }
}

function snapshotPath(chainId: string): string | null {
  switch (chainId) {
    case BASE_CHAIN_ID:
      return join(process.cwd(), "data", "volume-snapshots", "base.json");
    case BNB_CHAIN_ID:
      return join(process.cwd(), "data", "volume-snapshots", "bnb.json");
    case ROBINHOOD_CHAIN_ID:
      return join(process.cwd(), "data", "volume-snapshots", "robinhood.json");
    case SOLANA_CHAIN_ID:
      return join(process.cwd(), "data", "volume-snapshots", "solana.json");
    default:
      return null;
  }
}

export function countedVolumeSymbolExcluded(symbol: string): boolean {
  return EXCLUDED_SYMBOLS.has(symbol.trim().toLowerCase());
}

function laneOf(value: unknown): InstrumentKind {
  if (value === "etf") return "etf";
  if (value === "private" || value === "preipo") return "private";
  return "equity";
}

function readPools(value: unknown): AssetPoolMark[] {
  if (!Array.isArray(value)) return [];
  const pools: AssetPoolMark[] = [];
  for (const raw of value) {
    if (!raw || typeof raw !== "object") continue;
    const row = raw as Record<string, unknown>;
    const pairAddress = typeof row.pairAddress === "string" ? row.pairAddress.trim() : "";
    if (!pairAddress) continue;
    const dexId = typeof row.dexId === "string" && row.dexId.trim() ? row.dexId.trim() : "unknown";
    pools.push({
      pairAddress,
      dexId,
      volume24hUsd: asNonNegativeNumber(row.volume24hUsd),
      liquidityUsd: asNonNegativeNumber(row.liquidityUsd),
      priceUsd: asNonNegativeNumber(row.priceUsd),
    });
  }
  return pools;
}

/**
 * Positive counted volume on the newest closed day that stored per-asset rows.
 * A later totals-only day does not erase those rows. The in-progress Eastern
 * day is not used. Null and zero stay out: they are not "any volume".
 */
export function countedAssetsFromPayload(payload: unknown, nowT: number): CountedAsset[] {
  const today = easternDayKey(nowT);
  if (!today || !payload || typeof payload !== "object") return [];
  const list = (payload as { records?: unknown }).records;
  if (!Array.isArray(list)) return [];
  let bestDate = "";
  let bestRows: unknown[] = [];
  for (const raw of list) {
    if (!raw || typeof raw !== "object") continue;
    const rec = raw as Record<string, unknown>;
    if (typeof rec.hour === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}$/.test(rec.hour)) continue;
    const date = typeof rec.date === "string" && /^\d{4}-\d{2}-\d{2}$/.test(rec.date) ? rec.date : "";
    if (!date || date >= today || !Array.isArray(rec.assets) || rec.assets.length === 0) continue;
    if (date < bestDate) continue;
    bestDate = date;
    bestRows = rec.assets;
  }
  const byAddress = new Map<string, CountedAsset>();
  for (const raw of bestRows) {
    if (!raw || typeof raw !== "object") continue;
    const row = raw as Record<string, unknown>;
    const address = typeof row.address === "string" ? row.address.trim() : "";
    const symbol = typeof row.symbol === "string" ? row.symbol.trim() : "";
    if (!address || !symbol || countedVolumeSymbolExcluded(symbol)) continue;
    const volume24hUsd = asNonNegativeNumber(row.volume24hUsd);
    if (volume24hUsd === null || volume24hUsd <= 0) continue;
    const issuer = typeof row.issuer === "string" && row.issuer.trim() ? row.issuer.trim() : null;
    byAddress.set(equityCardRangeAddressKey(address), {
      address,
      symbol,
      issuer,
      instrumentKind: laneOf(row.instrumentKind),
      volume24hUsd,
      displayedLiquidityUsd: asNonNegativeNumber(row.displayedLiquidityUsd),
      pools: readPools(row.pools),
      date: bestDate,
    });
  }
  return [...byAddress.values()];
}

function withCountedVolume(card: AssetSummary, counted: CountedAsset): AssetSummary {
  if (card.volume24hUsd !== null) return card;
  return {
    ...card,
    volume24hUsd: counted.volume24hUsd,
    volumeCoverage: "reported",
    volume24hCoverageComplete: true,
    coverageNote: card.coverageNote ?? `${COUNTED_VOLUME_NOTE} (${counted.date}).`,
  };
}

function cardFromCounted(counted: CountedAsset, chainId: string): AssetSummary | null {
  const identity = chainIdentity(chainId);
  if (!identity) return null;
  const dexIds = new Set(counted.pools.map((pool) => pool.dexId));
  return {
    chainId: identity.chainId,
    sourceId: identity.sourceId,
    sourceLabel: identity.sourceLabel,
    symbol: counted.symbol,
    name: counted.symbol,
    contractAddress: counted.address,
    issuer: identity.issuerLabel(counted.issuer),
    logoUrl: null,
    volume24hUsd: counted.volume24hUsd,
    displayedLiquidityUsd: counted.displayedLiquidityUsd,
    usdGLiquidityUsd: null,
    poolCount: counted.pools.length,
    dexCount: dexIds.size,
    pools: counted.pools,
    robinhoodReferencePriceUsd: null,
    dexMedianPriceUsd: null,
    premiumDiscountPct: null,
    top3ConcentrationPct: null,
    liquidityCoverageComplete: counted.displayedLiquidityUsd !== null,
    volume24hCoverageComplete: true,
    instrumentKind: counted.instrumentKind,
    volumeCoverage: "reported",
    coverageNote: `${COUNTED_VOLUME_NOTE} (${counted.date}).`,
    priceChange24hPct: null,
  };
}

/**
 * With volume means counted snapshot volume.
 * A card whose live read is null takes the latest closed per-asset figure.
 * A counted token the registry did not list is added in the snapshot lane.
 * A live figure that is already present is left as it is.
 */
export function mergeCountedVolumeLanes(lanes: VolumeLanes, counted: readonly CountedAsset[], chainId: string): VolumeLanes {
  const byAddress = new Map(counted.map((asset) => [equityCardRangeAddressKey(asset.address), asset]));
  const seen = new Set<string>();
  const apply = (cards: readonly AssetSummary[]) =>
    cards.map((card) => {
      const key = equityCardRangeAddressKey(card.contractAddress);
      seen.add(key);
      const row = byAddress.get(key);
      return row ? withCountedVolume(card, row) : card;
    });
  const assets = apply(lanes.assets);
  const etfAssets = apply(lanes.etfAssets);
  const privateAssets = apply(lanes.privateAssets);
  for (const row of counted) {
    const key = equityCardRangeAddressKey(row.address);
    if (seen.has(key)) continue;
    const card = cardFromCounted(row, chainId);
    if (!card) continue;
    seen.add(key);
    if (card.instrumentKind === "etf") etfAssets.push(card);
    else if (card.instrumentKind === "private") privateAssets.push(card);
    else assets.push(card);
  }
  return { assets, etfAssets, privateAssets };
}

export async function loadCountedAssets(chainId: string, nowT = Date.now() / 1000): Promise<CountedAsset[]> {
  const path = snapshotPath(chainId);
  if (!path) return [];
  try {
    const payload = JSON.parse(await readFile(path, "utf8")) as unknown;
    return countedAssetsFromPayload(payload, nowT);
  } catch {
    return [];
  }
}
