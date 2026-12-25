/**
 * What the stock cost, on /inventory's «Обзор».
 *
 * It is the admin role's only (`core/stock_cost.py`, the owner's decision of
 * 2026-12-08). For anybody else the server answers every figure computed from
 * the purchase price with null, and ranks by the excess at sale price instead
 * of at cost. The page reads the answer it got, never the role, so a label can
 * never sit over figures of the other kind: what is null is not drawn, and the
 * money a block is measured in is the one the answer carries.
 */
import type {
  Concentration,
  CostQuality,
  GmroiDistribution,
  InventoryAnalysisItem,
  InventoryAnalysisResponse,
  InventoryTurnoverResponse,
  LiquidationSummary,
  QuadrantCell,
} from '../types/api'

/** Whether a list of products or brands carries the cost: the admin's does. */
export function listShowsCost(rows: readonly { costBasis: number | null }[]): boolean {
  return rows.some((r) => r.costBasis !== null)
}

/** Whether an analysis answer carries the cost: the admin's does. */
export function analysisShowsCost(data: Pick<InventoryAnalysisResponse, 'concentration'>): boolean {
  return data.concentration !== null
}

/** A product's excess over 60 days of supply: at cost in the admin's answer,
 *  at sale price in anybody else's. */
export function excessOf(it: Pick<InventoryAnalysisItem, 'excessCapitalCost' | 'excessSaleValue'>): number {
  return it.excessCapitalCost ?? it.excessSaleValue
}

/** A matrix cell's money: its stock at cost for the admin, at sale price for
 *  anybody else. */
export function cellMoney(cell: QuadrantCell): number {
  return cell.costBasis ?? cell.saleValue
}

export interface FrozenCapital {
  value: number
  /** Whether `value` is at purchase price: the admin's answer. */
  atCost: boolean
  /** What holding it costs a year; no figure without the purchase price. */
  carryingAnnual: number | null
}

/** The stock above the optimal days of supply: at cost for the admin, at sale
 *  price for anybody else. Null when there is none. */
export function frozenCapital(excess: InventoryTurnoverResponse['excess']): FrozenCapital | null {
  const { excessCost, excessValue, carryingCostAnnual } = excess
  const value = excessCost ?? excessValue
  if (value <= 0) return null
  return { value, atCost: excessCost !== null, carryingAnnual: carryingCostAnnual }
}

export interface CapitalAtRisk {
  concentration: Concentration
  costQuality: CostQuality
  gmroi: GmroiDistribution
  liquidation: LiquidationSummary & { costBasis: number; carryingCostSavedPerYear: number }
}

/** The capital-at-risk panel's figures, or null when the answer has no cost
 *  to build it from. */
export function capitalAtRisk(data: InventoryAnalysisResponse): CapitalAtRisk | null {
  const { concentration, costQuality, gmroiDistribution, liquidationSummary: liq } = data
  if (concentration === null || costQuality === null || gmroiDistribution === null) return null
  if (liq.costBasis === null || liq.carryingCostSavedPerYear === null) return null
  return {
    concentration,
    costQuality,
    gmroi: gmroiDistribution,
    liquidation: { ...liq, costBasis: liq.costBasis, carryingCostSavedPerYear: liq.carryingCostSavedPerYear },
  }
}
