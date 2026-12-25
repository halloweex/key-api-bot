/**
 * Invented stock for /inventory's «Обзор»: six products of four brands, each
 * figure computed from a few typed by hand, so the answers add up. Shared by
 * the overview's stories and its tests. The costs are uneven on purpose: the
 * products ranked by their excess at cost and at sale price come out in
 * different orders (DEMO-03 and DEMO-05 swap), and so do the brands.
 *
 * The `*WithoutCost` answers are the same stock as the server answers anybody
 * but an admin (`core/stock_cost.py`): every figure computed from the purchase
 * price null, and the lists ranked by the stock at sale price.
 */
import type {
  AbcClass,
  BrandRotationItem,
  DeadStockDecision,
  InventoryAnalysisItem,
  InventoryAnalysisResponse,
  InventoryTurnoverResponse,
  QuadrantMatrix,
  StockAction,
  StockSummaryResponse,
  VelocityTier,
} from '../types/api'

const OPTIMAL_DAYS = 60

interface Typed {
  offerId: number
  sku: string
  name: string
  brand: string
  categoryName: string
  abcClass: AbcClass
  velocityTier: VelocityTier
  units: number
  price: number
  unitCost: number
  qtySold30d: number
  qtySold90d: number
  daysSinceSale: number | null
  daysInStock: number
  decision: DeadStockDecision
}

function item(t: Typed): InventoryAnalysisItem {
  const adv30 = t.qtySold30d / 30
  const adv90 = t.qtySold90d / 90
  const excessUnits = Math.max(0, t.units - adv90 * OPTIMAL_DAYS)
  const costBasis = t.units * t.unitCost
  const revenue90d = t.qtySold90d * t.price
  const annualGrossProfit = (t.qtySold90d * (t.price - t.unitCost) * 365) / 90
  return {
    offerId: t.offerId,
    sku: t.sku,
    name: t.name,
    brand: t.brand,
    categoryName: t.categoryName,
    abcClass: t.abcClass,
    velocityTier: t.velocityTier,
    units: t.units,
    price: t.price,
    purchasedPrice: t.unitCost,
    effectiveUnitCost: t.unitCost,
    costQuality: 'actual',
    saleValue: t.units * t.price,
    costBasis,
    excessCapitalCost: excessUnits * t.unitCost,
    excessSaleValue: excessUnits * t.price,
    daysSinceSale: t.daysSinceSale,
    daysInStock: t.daysInStock,
    daysOfSupply: adv90 > 0 ? Math.round(t.units / adv90) : null,
    qtySold30d: t.qtySold30d,
    qtySold90d: t.qtySold90d,
    revenue30d: t.qtySold30d * t.price,
    revenue90d,
    avgDailySales30d: Math.round(adv30 * 1000) / 1000,
    avgDailySales90d: Math.round(adv90 * 1000) / 1000,
    velocityRatio30to90: adv90 > 0 ? Math.round((adv30 / adv90) * 100) / 100 : null,
    annualGrossProfit,
    gmroi: costBasis > 0 ? annualGrossProfit / costBasis : null,
    npvHold: annualGrossProfit * 0.5 - costBasis * 0.25,
    npvLiquidate: t.units * t.price * 0.5 - costBasis,
    decision: t.decision,
  }
}

/** The admin's answer, ranked by the excess at cost as the server ranks it. */
export const SKUS: InventoryAnalysisItem[] = [
  item({ offerId: 1, sku: 'DEMO-01', name: 'Тонер «Вода»', brand: 'Brand A', categoryName: 'Тонери',
    abcClass: 'A', velocityTier: 'hot', units: 30, price: 600, unitCost: 260, qtySold30d: 40,
    qtySold90d: 110, daysSinceSale: 1, daysInStock: 300, decision: 'HOLD' }),
  item({ offerId: 2, sku: 'DEMO-02', name: 'Крем «Ніч»', brand: 'Brand A', categoryName: 'Креми',
    abcClass: 'B', velocityTier: 'cold', units: 40, price: 900, unitCost: 300, qtySold30d: 3,
    qtySold90d: 12, daysSinceSale: 9, daysInStock: 420, decision: 'PROMO' }),
  item({ offerId: 3, sku: 'DEMO-03', name: 'Маска «Глина»', brand: 'Brand B', categoryName: 'Маски',
    abcClass: 'C', velocityTier: 'frozen', units: 50, price: 300, unitCost: 60, qtySold30d: 0,
    qtySold90d: 1, daysSinceSale: 75, daysInStock: 610, decision: 'LIQUIDATE' }),
  item({ offerId: 4, sku: 'DEMO-04', name: 'Сироватка «Світло»', brand: 'Brand C', categoryName: 'Сироватки',
    abcClass: 'A', velocityTier: 'healthy', units: 20, price: 1200, unitCost: 500, qtySold30d: 9,
    qtySold90d: 30, daysSinceSale: 2, daysInStock: 200, decision: 'HOLD' }),
  item({ offerId: 5, sku: 'DEMO-05', name: 'Пінка «Ранок»', brand: 'Brand D', categoryName: 'Очищення',
    abcClass: 'B', velocityTier: 'warm', units: 25, price: 450, unitCost: 400, qtySold30d: 4,
    qtySold90d: 15, daysSinceSale: 6, daysInStock: 150, decision: 'HOLD' }),
  item({ offerId: 6, sku: 'DEMO-06', name: 'Патчі «Сон»', brand: 'Brand B', categoryName: 'Патчі',
    abcClass: 'C', velocityTier: 'frozen', units: 12, price: 350, unitCost: 120, qtySold30d: 0,
    qtySold90d: 0, daysSinceSale: null, daysInStock: 380, decision: 'LIQUIDATE' }),
].sort((a, b) => (b.excessCapitalCost ?? 0) - (a.excessCapitalCost ?? 0) || a.offerId - b.offerId)

const SKU_COST_FIELDS = [
  'purchasedPrice', 'effectiveUnitCost', 'costQuality', 'costBasis', 'excessCapitalCost',
  'annualGrossProfit', 'gmroi', 'npvHold', 'npvLiquidate',
] as const

/** The same products as anybody but an admin gets them. */
export function skusWithoutCost(items: InventoryAnalysisItem[] = SKUS): InventoryAnalysisItem[] {
  return items
    .map((it) => ({ ...it, ...Object.fromEntries(SKU_COST_FIELDS.map((k) => [k, null])) }) as InventoryAnalysisItem)
    .sort((a, b) => b.excessSaleValue - a.excessSaleValue || a.offerId - b.offerId)
}

function health(days: number | null): BrandRotationItem['health'] {
  if (days === null || days > 365) return 'critical'
  if (days > 200) return 'poor'
  if (days > 120) return 'warning'
  if (days > 60) return 'ok'
  return 'great'
}

/** The admin's brands, ranked by their stock at cost. */
export const BRANDS: BrandRotationItem[] = Array.from(new Set(SKUS.map((s) => s.brand ?? '—')))
  .map((brand) => {
    const own = SKUS.filter((s) => s.brand === brand)
    const sum = (f: (s: InventoryAnalysisItem) => number) => own.reduce((acc, s) => acc + f(s), 0)
    const costBasis = sum((s) => s.costBasis ?? 0)
    const saleValue = sum((s) => s.saleValue)
    const revenue90d = sum((s) => s.revenue90d)
    const annualGrossProfit = sum((s) => s.annualGrossProfit ?? 0)
    const frozenSkus = own.filter((s) => s.velocityTier === 'frozen' || s.velocityTier === 'cold').length
    const days = revenue90d > 0 && saleValue > 0 ? Math.floor((saleValue * 90) / revenue90d) : null
    return {
      brand,
      skuCount: own.length,
      frozenSkus,
      frozenShare: frozenSkus / own.length,
      units: sum((s) => s.units),
      costBasis,
      saleValue,
      revenue90d,
      qtySold90d: sum((s) => s.qtySold90d),
      annualGrossProfit,
      rotationDays: days,
      gmroi: costBasis > 0 ? annualGrossProfit / costBasis : null,
      health: health(days),
    }
  })
  .sort((a, b) => (b.costBasis ?? 0) - (a.costBasis ?? 0) || a.brand.localeCompare(b.brand))

/** The same brands as anybody but an admin gets them. */
export function brandsWithoutCost(brands: BrandRotationItem[] = BRANDS): BrandRotationItem[] {
  return brands
    .map((b) => ({ ...b, costBasis: null, annualGrossProfit: null, gmroi: null }))
    .sort((a, b) => b.saleValue - a.saleValue || a.brand.localeCompare(b.brand))
}

const TIERS: VelocityTier[] = ['hot', 'healthy', 'warm', 'cold', 'frozen']

function matrixOf(items: InventoryAnalysisItem[]): QuadrantMatrix {
  const empty = () => Object.fromEntries(TIERS.map((t) => [t, {
    skuCount: 0, units: 0, costBasis: 0, saleValue: 0, revenue90d: 0,
  }])) as QuadrantMatrix[AbcClass]
  const matrix: QuadrantMatrix = { A: empty(), B: empty(), C: empty() }
  for (const it of items) {
    const cell = matrix[it.abcClass][it.velocityTier]
    cell.skuCount += 1
    cell.units += it.units
    cell.costBasis = (cell.costBasis ?? 0) + (it.costBasis ?? 0)
    cell.saleValue += it.saleValue
    cell.revenue90d += it.revenue90d
  }
  return matrix
}

const status = (skuCount: number, quantity: number, value: number, valuePercent: number) =>
  ({ skuCount, quantity, value, valuePercent })

/** The admin's analysis: every block filled. */
export const ANALYSIS: InventoryAnalysisResponse = (() => {
  const liq = SKUS.filter((s) => s.decision === 'LIQUIDATE')
  const totalCost = SKUS.reduce((a, s) => a + (s.costBasis ?? 0), 0)
  const totalExcess = SKUS.reduce((a, s) => a + (s.excessCapitalCost ?? 0), 0)
  const band = (topN: number) => {
    const head = SKUS.slice(0, topN).reduce((a, s) => a + (s.excessCapitalCost ?? 0), 0)
    return { topN, excessCapitalCost: head, share: totalExcess > 0 ? head / totalExcess : 0 }
  }
  return {
    summary: {
      healthy: status(2, 50, 42_000, 40.4),
      overstocked: status(1, 25, 11_250, 10.8),
      atRisk: status(1, 40, 36_000, 34.6),
      deadStock: status(1, 50, 15_000, 14.4),
      neverSold: status(1, 12, 4_200, 4),
      total: { skuCount: 6, quantity: 177, value: 104_000 },
    },
    agingBuckets: [
      { bucket: '0-30', skuCount: 3, units: 75, value: 53_250 },
      { bucket: '31-90', skuCount: 1, units: 50, value: 15_000 },
      { bucket: 'never', skuCount: 1, units: 12, value: 4_200 },
    ],
    categoryThresholds: [],
    items: SKUS,
    quadrantMatrix: matrixOf(SKUS),
    concentration: { totalExcessCapitalCost: totalExcess, totalCostBasis: totalCost,
      top10: band(10), top20: band(20), top50: band(50) },
    costQuality: { actualSkus: 6, fallbackSkus: 0, actualPct: 100, actualCostBasis: totalCost,
      fallbackCostBasis: 0 },
    gmroiDistribution: { median: 1.4, p25: 0.4, p75: 2.6, under100Count: 2,
      under100CostBasis: 8_440, benchmarkRange: [2, 4] },
    liquidationSummary: {
      skuCount: liq.length,
      costBasis: liq.reduce((a, s) => a + (s.costBasis ?? 0), 0),
      saleValue: liq.reduce((a, s) => a + s.saleValue, 0),
      recoveryAtDiscount: liq.reduce((a, s) => a + s.saleValue * 0.5, 0),
      carryingCostSavedPerYear: liq.reduce((a, s) => a + (s.costBasis ?? 0) * 0.25, 0),
      discount: 0.5,
    },
    params: { carryingRate: 0.25, liquidationDiscount: 0.5, optimalDays: OPTIMAL_DAYS },
    methodology: {
      description: 'Dynamic thresholds per category using P75, minimum 90 days, maximum 365 days',
      minimumThreshold: 90,
      defaultThreshold: 180,
      atRiskMultiplier: 0.7,
      velocityTiers: { hot: 'DOS ≤ 30', healthy: '30 < DOS ≤ 90', warm: '90 < DOS ≤ 180',
        cold: '180 < DOS ≤ 365', frozen: 'DOS > 365 or no sales in 90d' },
      optimalDays: OPTIMAL_DAYS,
    },
  }
})()

/** The same analysis as anybody but an admin gets it. */
export function analysisWithoutCost(data: InventoryAnalysisResponse = ANALYSIS): InventoryAnalysisResponse {
  const matrix = Object.fromEntries(Object.entries(data.quadrantMatrix).map(([abc, tiers]) => [
    abc, Object.fromEntries(Object.entries(tiers).map(([t, cell]) => [t, { ...cell, costBasis: null }])),
  ])) as QuadrantMatrix
  return {
    ...data,
    items: skusWithoutCost(data.items),
    quadrantMatrix: matrix,
    concentration: null,
    costQuality: null,
    gmroiDistribution: null,
    liquidationSummary: { ...data.liquidationSummary, costBasis: null, carryingCostSavedPerYear: null },
  }
}

export const ACTIONS: StockAction[] = [
  { offerId: 3, sku: 'DEMO-03', name: 'Маска «Глина»', brand: 'Brand B', categoryName: 'Маски',
    units: 50, value: 15_000, daysSinceSale: 75, daysInStock: 610, status: 'dead_stock',
    action: 'Discount 30%' },
]

/** The admin's turnover of the same six products over 30 days: the stock at
 *  both prices, and what of it lies above the optimal 26 days. */
export const TURNOVER: InventoryTurnoverResponse = (() => {
  const sum = (of: (s: InventoryAnalysisItem) => number) => SKUS.reduce((acc, s) => acc + of(s), 0)
  const valueSale = sum((s) => s.saleValue)
  const valueCost = sum((s) => s.costBasis ?? 0)
  const daily = sum((s) => s.revenue30d) / 30
  const dailyCost = sum((s) => s.qtySold30d * (s.purchasedPrice ?? 0)) / 30
  const optimalDays = 26
  const excessCost = Math.max(0, valueCost - dailyCost * optimalDays)
  const abc = (cls: AbcClass) => {
    const own = SKUS.filter((s) => s.abcClass === cls)
    const stockValue = own.reduce((acc, s) => acc + s.saleValue, 0)
    const revenue = own.reduce((acc, s) => acc + s.revenue90d, 0)
    return {
      skuCount: own.length,
      totalUnits: own.reduce((acc, s) => acc + s.units, 0),
      stockValue,
      revenue,
      stockPct: Math.round((1000 * stockValue) / valueSale) / 10,
      revenuePct: Math.round((1000 * revenue) / sum((s) => s.revenue90d)) / 10,
    }
  }
  return {
    turnover: { periodDays: 30, totalRevenue: daily * 30, actualDays: 30, dailyRevenue: daily, monthlyRevenue: daily * 30 },
    currentStock: { valueSale, valueCost, units: sum((s) => s.units), activeSkus: SKUS.length },
    kpis: {
      dsi: Math.round((10 * valueSale) / daily) / 10,
      turnoverRatio: Math.round((100 * daily * 365) / valueSale) / 100,
      stockToSales: Math.round((100 * valueSale) / (daily * 30)) / 100,
      benchmarks: { dsi: [30, 60], turnoverRatio: [4, 8], stockToSales: [1, 2] },
    },
    optimal: {
      leadTimeDays: 14, safetyDays: 7, bufferDays: 5, totalDays: optimalDays, totalValue: daily * optimalDays,
      maxAcceptableDays: 60, maxAcceptableValue: daily * 60,
    },
    excess: {
      excessValue: Math.max(0, valueSale - daily * optimalDays),
      excessCost,
      carryingCostAnnual: excessCost * 0.25,
    },
    sellThrough: { fastMovers: 2, slowMovers: 3, zeroVelocity: 1, avgSellThroughRate: 21.4, medianDaysOfSupply: 66 },
    abc: { A: abc('A'), B: abc('B'), C: abc('C'), imbalanceScore: 1.8 },
    topExcess: [],
  }
})()

/** The same turnover as anybody but an admin gets it. */
export function turnoverWithoutCost(data: InventoryTurnoverResponse = TURNOVER): InventoryTurnoverResponse {
  return {
    ...data,
    currentStock: { ...data.currentStock, valueCost: null },
    excess: { ...data.excess, excessCost: null, carryingCostAnnual: null },
  }
}

/** The stock's summary cards: the same products, and gift certificates worth
 *  ₴6 000 beside them, which the analysis of goods leaves out. */
export const STOCK_SUMMARY: StockSummaryResponse = {
  summary: {
    inStockCount: SKUS.length + 1,
    outOfStockCount: 2,
    lowStockCount: 1,
    totalQuantity: TURNOVER.currentStock.units + 6,
    totalReserve: 3,
    totalValue: TURNOVER.currentStock.valueSale + 6_000,
    reserveValue: 1_350,
    certificatesValue: 6_000,
    averageValue: TURNOVER.currentStock.valueSale + 4_500,
    avgDataPoints: 31,
  },
  topByQuantity: [...SKUS].sort((a, b) => b.units - a.units)
    .map((s) => ({ sku: s.sku, name: s.name, quantity: s.units, reserve: 0, price: s.price })),
  lowStock: [],
  lastSync: null,
}
