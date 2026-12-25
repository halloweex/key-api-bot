// API Response Types

export interface SummaryResponse {
  totalOrders: number
  totalRevenue: number
  avgCheck: number
  totalReturns: number
  returnRate: number
  startDate: string
  endDate: string
}

export interface ReturnOrder {
  id: number
  date: string
  amount: number
  statusId: number
  statusName: string
  source: string
  buyerId: number | null
  buyerName: string | null
  buyerPhone: string | null
  managerId: number | null
  managerName: string | null
}

export interface ReturnsResponse {
  returns: ReturnOrder[]
  count: number
  startDate: string
  endDate: string
}

export type CompareType = 'previous_period' | 'year_ago' | 'month_ago'

export interface RevenueForecastDaily {
  date: string
  predicted_revenue: number
  model_mae: number
  model_mape: number
}

/**
 * The month total's 80% range, from `/api/revenue/forecast` (2026-11-18):
 * the actual through yesterday plus the stored forecast of the days left
 * times the 10th and 90th percentiles of their simulated ratio to it.
 */
export interface RevenueForecastRange {
  lo: number
  hi: number
  coverage: number
  days_left: number
}

/**
 * What last year's big promotions of this month would add, their days still
 * ahead, at today's ordinary day — in 2024–2026, Black Friday alone. Never
 * inside the forecast or the range.
 */
export interface RevenueForecastBlackFriday {
  extra: number
  /** The morning's month: actual through yesterday + the days left's
   *  forecast + `extra`. Today's sales do not move it, as they do not the range. */
  total: number
  /** Last year's days still ahead, in ordinary days of that month. */
  size_days: number
  normal_day: number
  /** The first and last of last year's days counted. */
  last_year_start: string
  last_year_end: string
  /** November's is Black Friday; any other month's, a big promotion. */
  kind: 'black_friday' | 'big_promotion'
}

export interface RevenueForecast {
  actual_to_date: number
  predicted_remaining: number
  predicted_total: number
  daily_predictions: RevenueForecastDaily[]
  model_metrics: {
    mae: number
    mape: number
  }
  last_trained: string | null
  month_start: string
  month_end: string
  forecast_end?: string
  /** `/api/revenue/forecast` only, retail only; null when it cannot be said. */
  month_range?: RevenueForecastRange | null
  /** `/api/revenue/forecast` only; null unless last year's month had one ahead. */
  black_friday?: RevenueForecastBlackFriday | null
  /** `/api/revenue/forecast` only, retail only: the promotions planned now
   *  whose days overlap today..the month's end. `[]` when none is planned,
   *  null for another sales type or when it could not be read. */
  planned_promotions?: PlannedPromotion[] | null
}

/**
 * One planned promotion on the month's badge. `extra` is what a typical past
 * promotion of two days or more added — the median of the ones that raised
 * revenue visibly, so it is inflated — and null for Black Friday, which the
 * Black Friday line already covers. Never inside the point or the range.
 */
export interface PlannedPromotion {
  id: number
  name: string
  starts_on: string
  ends_on: string
  kind: PromotionKind
  extra: number | null
}

/**
 * Which of two measures the `revenue` series holds.
 *
 * `revenue`     — money that came in: SUM(grand_total).
 * `goods_value` — what the goods sold for: SUM(price_sold × quantity). This is
 *                 what a category or brand filter returns, because grand_total
 *                 is an order-level number and cannot be split by them.
 *
 * The two do not add up to each other, and the gap is almost entirely gift
 * certificates — goods paid for when the certificate was sold. The chart must
 * say which one it is showing; a series that steps by ~1.5% when a brand filter
 * goes on, under an unchanged axis label, is the defect this field exists for.
 */
export type RevenueMeasure = 'revenue' | 'goods_value'

export interface RevenueTrendResponse {
  labels: string[]
  revenue: number[]
  orders: number[]
  measure?: RevenueMeasure
  /** Present only for month buckets: labels are `MM.YYYY`, no comparison. */
  granularity?: 'monthly'
  comparison?: {
    labels: string[]
    revenue: number[]
    orders: number[]
    period?: {
      start: string
      end: string
      type: CompareType
    }
    totals?: {
      current: number
      previous: number
      growth_percent: number
    }
  }
  forecast?: RevenueForecast
}

/** One sold day — or month, by month — of `/api/revenue/customer-split`.
 *  `returning + new` is the trend's revenue there. */
export interface RevenueCustomerSplitPoint {
  /** The ISO date, or the trend's `MM.YYYY` label by month. */
  date: string
  returning: number
  new: number
}

/** The trend's bars split into returning and new customers' money: the
 *  chart's toggle «Постоянные и новые». Only the days that sold. */
export interface RevenueCustomerSplitResponse {
  granularity: 'daily' | 'monthly'
  start_date: string
  end_date: string
  points: RevenueCustomerSplitPoint[]
  returning_total: number
  new_total: number
  /** Returning's part of the period's money, 0..1; null when nothing sold. */
  returning_share: number | null
  /** The same over the same dates a year earlier; null for the whole history
   *  or a year ago that sold nothing. */
  previous_returning_share: number | null
  previous_period: { start: string; end: string } | null
  measure: RevenueMeasure
}

export interface SalesBySourceResponse {
  labels: string[]
  revenue: number[]
  orders: number[]
  backgroundColor: string[]
}

export interface TopProductsResponse {
  labels: string[]
  data: number[]
  percentages: number[]
  backgroundColor: string
}

export interface CategoryBreakdown {
  labels: string[]
  revenue: number[]
  quantity: number[]
  backgroundColor: string[]
  parentCategory?: string
}

export interface ProductPerformanceResponse {
  topByRevenue: {
    labels: string[]
    data: number[]
    quantities: number[]
    backgroundColor: string
  }
  categoryBreakdown: CategoryBreakdown
  metrics: {
    totalProducts: number
    totalRevenue: number
    totalQuantity: number
    avgProductRevenue: number
  }
}

export interface CustomerInsightsResponse {
  newVsReturning: {
    labels: string[]
    data: number[]
    backgroundColor: string[]
  }
  aovTrend: {
    labels: string[]
    /** Present only for month buckets: labels are `MM.YYYY`. */
    granularity?: 'monthly'
    datasets: Array<{
      label: string
      data: number[]
      borderColor?: string
      backgroundColor?: string
      fill?: boolean
      tension?: number
    }>
  }
  metrics: {
    totalCustomers?: number
    newCustomers: number
    returningCustomers: number
    totalOrders?: number
    repeatRate: number
    averageOrderValue: number
    // CLV metrics
    customerLifetimeValue?: number
    avgPurchaseFrequency?: number
    avgCustomerLifespanDays?: number
    purchaseFrequency?: number
    // All-time metrics
    totalCustomersAllTime?: number
    repeatCustomersAllTime?: number
    trueRepeatRate?: number
    avgOrdersPerCustomer?: number
  }
}

export interface BrandAnalyticsResponse {
  topByRevenue: {
    labels: string[]
    data: number[]
    backgroundColor: string
  }
  topByQuantity: {
    labels: string[]
    data: number[]
    backgroundColor: string
  }
  metrics: {
    totalBrands: number
    topBrand: string
    topBrandShare: number
  }
}

export interface PromocodeAnalyticsResponse {
  topByRevenue: {
    labels: string[]
    data: number[]
    orders: number[]
    backgroundColor: string[]
  }
  topByOrders: {
    labels: string[]
    data: number[]
    revenue: number[]
    backgroundColor: string[]
  }
  table: Array<{
    promocode: string
    orders: number
    revenue: number
    uniqueCustomers: number
    aov: number
  }>
  metrics: {
    totalCodes: number
    topCode: string
    topCodeShare: number
    promoOrders: number
    promoRevenue: number
    promoOrderShare: number
    promoCustomers: number
    promoAov: number
  }
}

export interface ExpenseSummaryResponse {
  byType: {
    labels: string[]
    data: number[]
    backgroundColor: string[]
  }
  trend: {
    labels: string[]
    data: number[]
  }
  metrics: {
    totalExpenses: number
    grossProfit: number
    profitMargin: number
    ordersWithExpenses: number
  }
}

export interface ProfitAnalysisResponse {
  labels: string[]
  revenue: number[]
  expenses: number[]
  profit: number[]
}

export interface Category {
  id: number
  name: string
}

export interface Brand {
  name: string
}

export interface Promocode {
  name: string
}

export interface ExpenseType {
  id: number
  name: string
  alias: string
}

// `duckdb` (DuckDB's row counts) left the answer in step 14's S14-17, and
// `duckdb_switch` (KS_DUCKDB and the opens it refused, never declared here) in
// S14-18. The page reads `version` alone (SidebarRail); `status` is `healthy`
// since S14-17.
export interface HealthResponse {
  status: string
  degraded_by: string[]
  version: string
  uptime_seconds: number
}

// ─── Goal Types ─────────────────────────────────────────────────────────────

export interface GoalData {
  amount: number
  isCustom: boolean
  suggestedAmount: number
  basedOnAverage: number
  trend: number
  confidence: 'high' | 'medium' | 'low'
}

export interface GoalsResponse {
  daily: GoalData
  weekly: GoalData
  monthly: GoalData
}

export interface GoalHistoryResponse {
  periodType: string
  average: number
  min: number
  max: number
  periodCount: number
  stdDev: number
  trend: number
  weeksAnalyzed: number
}

export interface SetGoalResponse {
  periodType: string
  amount: number
  isCustom: boolean
  calculatedGoal: number
  growthFactor: number
}

// ─── Smart Goal Types ─────────────────────────────────────────────────────────

/** How the month's automatic goal was built. `no_history`: the sales type
 *  has no history of its own, so it has no automatic goal and every period's
 *  amount is null (the owner's decision of 2026-11-19). `fallback` was a ₴3M
 *  default the server no longer sets. */
export type GoalCalculationMethod =
  'yoy_growth' | 'recent_trend' | 'historical_avg' | 'ml_forecast' | 'fallback' | 'no_history'

export interface SmartGoalData extends Omit<GoalData, 'amount' | 'suggestedAmount'> {
  /** Null when the period has no goal: no history of its own and none typed. */
  amount: number | null
  suggestedAmount: number | null
  weeklyBreakdown?: Record<number, number>  // week 1-5 -> goal amount
  lastYearRevenue?: number
  recent3MonthAvg?: number
  yoyGoal?: number
  recentGoal?: number
  mlForecastGoal?: number
  growthRate?: number
  seasonalityIndex?: number
  calculationMethod?: GoalCalculationMethod
  /** Null when no blend made the goal: the month average, or no goal. */
  blendWeights?: Record<string, number> | null
}

export interface SmartGoalsResponse {
  daily: SmartGoalData
  weekly: SmartGoalData & { weeklyBreakdown: Record<number, number> }
  monthly: SmartGoalData & {
    lastYearRevenue: number
    recent3MonthAvg: number
    yoyGoal: number
    recentGoal: number
    mlForecastGoal: number
    growthRate: number
    seasonalityIndex: number
    calculationMethod: GoalCalculationMethod
    blendWeights: Record<string, number> | null
  }
  metadata: {
    overallYoY: number
    monthlyYoY: number
    calculatedAt: string
  }
}

export interface SeasonalityIndex {
  month: number
  avg_revenue: number
  min_revenue: number
  max_revenue: number
  sample_size: number
  std_dev: number
  seasonality_index: number
  confidence: 'high' | 'medium' | 'low'
}

export interface GrowthMetrics {
  overall_yoy: number
  monthly_yoy: Record<number, number>
  yearly_data: Array<{ year: number; revenue: number }>
  sample_size: number
}

export interface GoalForecastResponse {
  targetYear: number
  targetMonth: number
  monthly: {
    /** Null: no history of its own (`calculationMethod` `no_history`). */
    goal: number | null
    lastYearRevenue: number
    recent3MonthAvg: number
    historicalAvg: number
    yoyGoal: number
    recentGoal: number
    growthRate: number
    seasonalityIndex: number
    confidence: 'high' | 'medium' | 'low'
    calculationMethod: GoalCalculationMethod
    mlForecastGoal: number
    blendWeights: Record<string, number> | null
  }
  weekly: {
    goal: number | null
    breakdown: Record<number, number>
    weights: Record<number, number>
  }
  daily: {
    goal: number | null
    daysInMonth: number
  }
  metadata: {
    overallYoY: number
    monthlyYoY: number
    calculatedAt: string
  }
}

// Stock types
export interface StockItem {
  sku: string
  quantity: number
  reserve: number
  price: number
  name: string | null
}

export interface StockSummaryResponse {
  summary: {
    inStockCount: number
    outOfStockCount: number
    lowStockCount: number
    totalQuantity: number
    totalReserve: number
    totalValue: number
    reserveValue: number
    /** The gift certificates' part of `totalValue`. */
    certificatesValue: number
    averageValue: number
    avgDataPoints: number
  }
  topByQuantity: StockItem[]
  lowStock: StockItem[]
  lastSync: string | null
}

// Inventory Trend types
export interface InventoryTrendResponse {
  labels: string[]
  quantity: number[]
  value: number[]
  reserve: number[]
  skuCount?: number[]
  valueChange?: number[]
  granularity: 'daily' | 'monthly'
  periodDays: number
  dataPoints: number
  summary?: {
    startValue: number
    endValue: number
    change: number
    changePercent: number
    minValue: number
    maxValue: number
  }
}

// ─── V2 Inventory Analysis Types ─────────────────────────────────────────────

export interface DeadStockStatusSummary {
  skuCount: number
  quantity: number
  value: number
  valuePercent: number
}

export interface AgingBucket {
  bucket: string
  skuCount: number
  units: number
  value: number
}

export interface CategoryVelocity {
  categoryId: number | null
  categoryName: string
  sampleSize: number
  p50: number | null
  p75: number | null
  p90: number | null
  thresholdDays: number
}

export type VelocityTier = 'hot' | 'healthy' | 'warm' | 'cold' | 'frozen'
export type AbcClass = 'A' | 'B' | 'C'
export type DeadStockDecision = 'HOLD' | 'PROMO' | 'LIQUIDATE'

// What the stock cost is the admin role's only (`core/stock_cost.py`, the
// owner's decision of 2026-12-08): every figure computed from the purchase
// price is null for anybody else, and the lists come ranked by the excess at
// sale price (`excessSaleValue`) instead of at cost.
export interface InventoryAnalysisItem {
  // Identity
  offerId: number
  sku: string
  name: string | null
  brand: string | null
  categoryName: string | null
  abcClass: AbcClass
  velocityTier: VelocityTier
  // Stock
  units: number
  price: number
  purchasedPrice: number | null
  effectiveUnitCost: number | null
  costQuality: 'actual' | 'fallback' | null
  saleValue: number
  costBasis: number | null
  excessCapitalCost: number | null
  /** The stock above 60 days of supply at its price: anybody's ranking. */
  excessSaleValue: number
  // Aging
  daysSinceSale: number | null
  daysInStock: number | null
  daysOfSupply: number | null
  // Sales
  qtySold30d: number
  qtySold90d: number
  revenue30d: number
  revenue90d: number
  avgDailySales30d: number
  avgDailySales90d: number
  velocityRatio30to90: number | null
  // Profitability (the admin's only)
  annualGrossProfit: number | null
  gmroi: number | null
  npvHold: number | null
  npvLiquidate: number | null
  decision: DeadStockDecision
  // Back-compat aliases (legacy code uses these)
  id?: number
  quantity?: number
  value?: number
  status?: 'healthy' | 'overstocked' | 'at_risk' | 'dead_stock' | 'never_sold'
  thresholdDays?: number
}

export interface QuadrantCell {
  skuCount: number
  units: number
  costBasis: number | null
  saleValue: number
  revenue90d: number
}

export type QuadrantMatrix = Record<AbcClass, Record<VelocityTier, QuadrantCell>>

export interface ConcentrationBand {
  topN: number
  excessCapitalCost: number
  share: number
}

export interface Concentration {
  totalExcessCapitalCost: number
  totalCostBasis: number
  top10: ConcentrationBand
  top20: ConcentrationBand
  top50: ConcentrationBand
}

export interface CostQuality {
  actualSkus: number
  fallbackSkus: number
  actualPct: number
  actualCostBasis: number
  fallbackCostBasis: number
}

export interface GmroiDistribution {
  median: number
  p25: number
  p75: number
  under100Count: number
  under100CostBasis: number
  benchmarkRange: [number, number]
}

// Same shape as InventoryAnalysisItem — re-exported for clarity in SKU table consumers
export type SkuRotationItem = InventoryAnalysisItem

export interface BrandRotationItem {
  brand: string
  skuCount: number
  frozenSkus: number
  frozenShare: number
  units: number
  costBasis: number | null
  saleValue: number
  revenue90d: number
  qtySold90d: number
  annualGrossProfit: number | null
  rotationDays: number | null
  gmroi: number | null
  health: 'great' | 'ok' | 'warning' | 'poor' | 'critical'
}

export interface LiquidationSummary {
  skuCount: number
  costBasis: number | null
  saleValue: number
  recoveryAtDiscount: number
  carryingCostSavedPerYear: number | null
  discount: number
}

export interface InventoryAnalysisResponse {
  summary: {
    healthy: DeadStockStatusSummary
    overstocked: DeadStockStatusSummary
    atRisk: DeadStockStatusSummary
    deadStock: DeadStockStatusSummary
    neverSold: DeadStockStatusSummary
    total: {
      skuCount: number
      quantity: number
      value: number
    }
  }
  agingBuckets: AgingBucket[]
  categoryThresholds: CategoryVelocity[]
  items: InventoryAnalysisItem[]
  quadrantMatrix: QuadrantMatrix
  concentration: Concentration | null
  costQuality: CostQuality | null
  gmroiDistribution: GmroiDistribution | null
  liquidationSummary: LiquidationSummary
  params: {
    carryingRate: number
    liquidationDiscount: number
    optimalDays: number
  }
  methodology: {
    description: string
    minimumThreshold: number
    defaultThreshold: number
    atRiskMultiplier: number
    velocityTiers: Record<VelocityTier, string>
    optimalDays: number
  }
}

export interface StockAction {
  offerId: number
  sku: string
  name: string | null
  brand: string | null
  categoryName: string | null
  units: number
  value: number
  daysSinceSale: number | null
  daysInStock: number | null
  status: string
  action: string
}

export interface RestockAlert {
  offerId: number
  sku: string
  name: string | null
  brand: string | null
  unitsLeft: number
  daysSinceSale: number | null
  alertLevel: 'OUT_OF_STOCK' | 'CRITICAL' | 'LOW'
}

// ─── Stock by warehouse (GET /api/stocks/warehouses, core/warehouse_stocks.py) ─

export type WarehouseKey = 'all' | 'warehouse' | 'store'

export interface WarehouseGood {
  id: number
  name: string | null
  brand: string | null
  /** Available (quantity less reserve) in each place. */
  warehouse: number
  store: number
  /** Units over `rules.salesDays`: online in `onlineOut`, the store's in `toStore`. */
  sold: number
  /** How many to bring to the store; `toStore` only. */
  move?: number
}

export interface WarehouseStocksResponse {
  /** When KeyCRM was read; null before the first sync has written it. */
  asOf: string | null
  stale: boolean
  rules: { salesDays: number; storeLowDays: number; storeTargetDays: number }
  totals: Record<WarehouseKey, { units: number; goods: number }>
  onlineOut: WarehouseGood[]
  toStore: WarehouseGood[]
}

// ─── «Дозаказ» (GET /api/stocks/restock, core/restock.py) ───────────────────

export type RestockStatus = 'out' | 'urgent' | 'soon' | 'long_out' | 'ok'

export interface RestockItem {
  id: number
  name: string | null
  brand: string | null
  price: number | null
  /** Quantity less reserve, summed over the product's offers. */
  available: number
  status: RestockStatus
  /** Days the stock lasts at the pace; 0 with nothing available, null with no pace. */
  coverDays: number | null
  orderQty: number | null
  /** Everything that leaves the shelf a month: sales, gifts, internal shipments. */
  unitsMonth: number | null
  revMonth: number | null
  /** Null for anybody but an admin, and with no purchase price. */
  gpMonth: number | null
  noCost: boolean | null
  wholesaleShare: number | null
  monthsSold12: number
  lastPaid: string | null
  lastIn: string | null
  /** Ordinary days of the last 90 with nothing to sell; null when the records do not tell. */
  outDays90: number | null
  /** The days the pace was read over: 90, or 180 for a short stretch on the shelf. */
  paceWindow: number
  seasonal: boolean
  /** Long gone, and a steady earner while it sold: listed among all goods. */
  longOutShown: boolean
  /** Marked «больше не закупаем»: the mark, which covers this product alone
   *  or its whole brand; null while it is purchased. A stopped product has no
   *  order. Absent from an answer the server gave before marks existed. */
  stop?: RestockStop | null
}

/** A product taken off purchasing, as the restock answer names it. */
export interface RestockStop {
  /** The mark's id: `DELETE /api/assortment/stops/{id}` purchases again. */
  id: number
  /** The brand when the mark covers the whole brand; null for the product alone. */
  brand: string | null
  /** The Kyiv day it was marked, YYYY-MM-DD. */
  since: string
}

/** What `POST /api/assortment/stops` takes: one product or a whole brand. */
export type PurchaseStopIn = { productId: number } | { brand: string }

/** One mark of `/api/assortment/stops`: exactly one of `productId`, `brand`.
 *  Who made it is not said, only whether it was the reader. */
export interface PurchaseStop {
  id: number
  productId: number | null
  /** The product's name for a product's mark; null for a brand's. */
  name: string | null
  brand: string | null
  note: string | null
  stoppedAt: string
  stoppedByMe: boolean
}

export interface RestockRules {
  window: number
  longWindow: number
  minRateDays: number
  safetyDays: number
  reviewDays: number
  targetCoverDays: number
  longOutDays: number
  longOutMinMonths: number
  longOutMinGpMonth: number
}

export interface RestockResponse {
  asOf: string
  leadTime: number
  showsProfit: boolean
  rules: RestockRules
  items: RestockItem[]
}

/** One product of the assortment matrix (`GET /api/assortment/matrix`): the
 *  rule's own figures over its last `monthsOf` months, retail only. A figure
 *  the product's roles do not give is null. */
export interface AssortmentMatrixMember {
  productId: number
  roles: Array<'profit_core' | 'traffic'>
  /** Retail profit a month; the admin role only, null for anybody else. */
  retailGpMonth: number | null
  /** Months with retail sales (the profit core's rule). */
  coreMonths: number | null
  /** The window's months it was in the catalogue: what the core rule judges
   *  `coreMonths` against, so a product added in September sells 3 of 3. */
  coreMonthsOf: number | null
  /** New customers whose first order held it (the traffic rule). */
  newCustomers: number | null
  /** Their share of all the shop's new customers, 0..1. */
  newShare: number | null
  /** Months it brought new customers (the traffic rule). */
  newMonths: number | null
}

export interface AssortmentMatrixResponse {
  asOf: string
  /** The rule's whole months, `to` inclusive. */
  window: { from: string; to: string }
  monthsOf: number
  sizes: { profit_core?: number; traffic?: number }
  members: AssortmentMatrixMember[]
}

// ─── Inventory Turnover Types ────────────────────────────────────────────────

export interface ABCClassData {
  skuCount: number
  totalUnits: number
  stockValue: number
  revenue: number
  stockPct: number
  revenuePct: number
}

export interface ABCSkuItem {
  offerId: number
  sku: string
  name: string
  brand: string | null
  categoryName: string | null
  units: number
  value: number
  price: number
  revenue90d: number
  qtySold90d: number
}

export interface TopExcessItem {
  offerId: number
  sku: string
  name: string | null
  brand: string | null
  categoryName: string | null
  units: number
  value: number
  daysOfSupply: number | null
  sellThroughRate: number
  avgDailySales: number
  revenue90d: number
}

export interface InventoryTurnoverResponse {
  turnover: {
    periodDays: number
    totalRevenue: number
    actualDays: number
    dailyRevenue: number
    monthlyRevenue: number
  }
  currentStock: {
    valueSale: number
    valueCost: number | null
    units: number
    activeSkus: number
  }
  kpis: {
    dsi: number
    turnoverRatio: number
    stockToSales: number
    benchmarks: {
      dsi: [number, number]
      turnoverRatio: [number, number]
      stockToSales: [number, number]
    }
  }
  optimal: {
    leadTimeDays: number
    safetyDays: number
    bufferDays: number
    totalDays: number
    totalValue: number
    maxAcceptableDays: number
    maxAcceptableValue: number
  }
  excess: {
    excessValue: number                 // at sale price
    excessCost: number | null           // at purchase price: the admin's only
    carryingCostAnnual: number | null   // 25 % of excessCost a year
  }
  sellThrough: {
    fastMovers: number
    slowMovers: number
    zeroVelocity: number
    avgSellThroughRate: number
    medianDaysOfSupply: number | null
  }
  abc: {
    A: ABCClassData
    B: ABCClassData
    C: ABCClassData
    imbalanceScore: number
  }
  topExcess: TopExcessItem[]
}

// ─── Cohort Retention Types ─────────────────────────────────────────────────

export interface CohortData {
  month: string
  size: number
  retention: (number | null)[]
}

export interface CohortRetentionResponse {
  cohorts: CohortData[]
  retentionMonths: number
  summary: {
    totalCohorts: number
    totalCustomers: number
    avgRetention: Record<number, number>
  }
}

// Enhanced cohort data with revenue tracking
// A month that has not begun is null; one that has and brought nobody is 0.
export interface EnhancedCohortData {
  month: string
  size: number
  /** The index of the month still running, null when it lies past the last one
   *  shown. Its figures are so far, and no average counts them. */
  partialMonth: number | null
  retention: (number | null)[]         // customer retention %
  revenueRetention: (number | null)[]  // revenue retention %
  revenue: (number | null)[]           // absolute revenue per month
}

export interface CohortInsights {
  retentionTrend: {
    recentM1: number
    olderM1: number
    delta: number
    direction: 'improving' | 'declining' | 'stable'
  } | null
  cohortQualityTrend: {
    bestCohort: { month: string; score: number }
    worstCohort: { month: string; score: number }
    latestScore: number
    avgScore: number
  } | null
  revenueImpact: {
    bestM1: number
    potentialExtraCustomers: number
    potentialExtraRevenue: number
    monthlyPotential: number
  } | null
  decayAnalysis: {
    halfLifeMonth: number | null
    /** The month from which every step down is a small one, and its own average. */
    stabilizationMonth: number | null
    stabilizationRetention: number | null
    /** The last month with an average, and that average. */
    terminalMonth: number
    terminalRetention: number
    m1ToM3Drop: number | null
  } | null
}

export interface EnhancedCohortRetentionResponse {
  cohorts: EnhancedCohortData[]
  retentionMonths: number
  summary: {
    totalCohorts: number
    totalCustomers: number
    avgCustomerRetention: Record<number, number>
    avgRevenueRetention: Record<number, number> | null
    totalRevenue: number | null
  }
  insights: CohortInsights
}

// Days to second purchase (purchase timing)
export interface PurchaseTimingBucket {
  bucket: string  // "0-30", "31-60", etc.
  customers: number
  avgDays: number
  percentage: number
}

export interface PurchaseTimingResponse {
  buckets: PurchaseTimingBucket[]
  summary: {
    totalRepeatCustomers: number
    medianDays: number | null
    avgDays: number | null
  }
}

// Cohort LTV (lifetime value)
export interface CohortLTVData {
  month: string
  customerCount: number
  cumulativeRevenue: number[]  // by month index, finished months only
  avgLTV: number | null
}

export interface CohortLTVResponse {
  cohorts: CohortLTVData[]
  summary: {
    /** Through M`throughMonth`, over the `cohortsCompared` that old. */
    avgLTV: number | null
    throughMonth: number | null
    cohortsCompared: number
    bestCohort: string | null
    bestCohortLTV: number | null
  }
}

// At-risk customers
export interface AtRiskCohort {
  cohort: string
  totalCustomers: number
  atRiskCount: number
  atRiskPct: number
  atRiskRevenue: number
  avgOrdersAtRisk: number
  churnedCount: number
  churnedPct: number
  churnedRevenue: number
}

export interface AtRiskResponse {
  cohorts: AtRiskCohort[]
  /** At risk past the first, lost past the second. */
  daysThreshold: number
  churnDaysThreshold: number
  summary: {
    totalAtRisk: number
    totalCustomers: number
    overallAtRiskPct: number
    totalChurned: number
    churnPct: number
  }
}

// ─── User & Permissions Types ─────────────────────────────────────────────────

/** The *level*: how deep, not which area. Areas are `allowed_features`. */
export type UserRole = 'admin' | 'editor' | 'viewer'

export interface User {
  id: number
  username: string
  first_name: string
  last_name: string
  photo_url: string
  role: UserRole
}

export interface FeaturePermissions {
  view: boolean
  edit: boolean
  delete: boolean
}

export interface Permissions {
  dashboard: FeaturePermissions
  expenses: FeaturePermissions
  inventory: FeaturePermissions
  analytics: FeaturePermissions
  customers: FeaturePermissions
  reports: FeaturePermissions
  user_management: FeaturePermissions
  sms: FeaturePermissions
  // The four pages that had no permission of their own until per-user tab
  // access existed. `margin` used to be gated on the admin role.
  traffic: FeaturePermissions
  products: FeaturePermissions
  marketing: FeaturePermissions
  margin: FeaturePermissions
  // The customer Telegram bot's activity (/tg-bot).
  tgbot: FeaturePermissions
}

// The features that are a page somebody can be given or denied on its own.
// Mirrors `core.permissions.TAB_FEATURES`, in the sidebar's order; the server
// also sends the list (`PermissionsMatrixResponse.tabs`), and this is the type
// the components index by.
export const TAB_FEATURES = [
  'dashboard', 'products', 'traffic', 'inventory', 'reports',
  'marketing', 'margin', 'expenses', 'sms', 'tgbot',
] as const

export type TabFeature = (typeof TAB_FEATURES)[number]

export interface UserPreferences {
  language: string
}

export interface CurrentUserResponse {
  user: User
  permissions: Permissions
  /** The tabs an admin ticked for this account, or null for "as the role". */
  allowed_features?: TabFeature[] | null
  preferences?: UserPreferences
}

// ─── Admin User Management Types ──────────────────────────────────────────────

export type UserStatus = 'pending' | 'approved' | 'denied' | 'frozen'

export interface AdminUser {
  user_id: number
  username: string | null
  first_name: string | null
  last_name: string | null
  photo_url: string | null
  role: UserRole
  status: UserStatus
  requested_at: string | null
  reviewed_at: string | null
  reviewed_by: number | null
  last_activity: string | null
  denial_count: number
  created_at: string | null
  /** Which tabs this account may open. `null` means "whatever the role gives". */
  allowed_features: TabFeature[] | null
}

export interface AdminUsersResponse {
  users: AdminUser[]
  count: number
}

// ─── Admin Permissions Matrix Types ──────────────────────────────────────────

export interface FeatureInfo {
  key: string
  name: string
  description: string
  /** True when the feature is a page that can be granted on its own. */
  tab?: boolean
  path?: string | null
}

export interface AccessPreset {
  key: string
  features: TabFeature[]
}

export interface RoleInfo {
  key: string
  name: string
  description: string
}

export interface PermissionsMatrixResponse {
  permissions: Record<UserRole, Record<string, FeaturePermissions>>
  features: FeatureInfo[]
  roles: RoleInfo[]
  tabs: TabFeature[]
  presets: AccessPreset[]
  /** What "no tab set" means per level; `null` is "not narrowed" (admin). */
  default_tabs: Record<UserRole, TabFeature[] | null>
}

export interface AccessRequest {
  user_id: number
  username: string | null
  first_name: string | null
  last_name: string | null
  requested_at: string | null
  denial_count: number
}

export interface AccessRequestsResponse {
  requests: AccessRequest[]
  count: number
}

export interface UpdateUserFeaturesResponse {
  success: boolean
  user_id: number
  allowed_features: TabFeature[] | null
}

export interface UpdatePermissionResponse {
  success: boolean
  role: string
  feature: string
  can_view: boolean
  can_edit: boolean
  can_delete: boolean
}

// ─── Traffic Analytics Types ────────────────────────────────────────────────

export interface TrafficMetric {
  orders: number
  revenue: number
}

export interface TrafficSummary {
  paid: TrafficMetric
  paid_confirmed: TrafficMetric
  paid_likely: TrafficMetric
  organic: TrafficMetric
  manager: TrafficMetric
  pixel_only: TrafficMetric
  unknown: TrafficMetric
}

/**
 * Buyers whose first order ever falls in the period, by the traffic that
 * order came from. People, not orders: a buyer whose first day carried orders
 * through two kinds of traffic is new in both, so these do not add up to
 * `total` the way the order buckets add up to `totals`.
 */
export interface TrafficNewCustomers {
  total: number
  summary: Record<keyof TrafficSummary, number>
  by_platform: Record<string, number>
  by_traffic_type: Record<string, number>
}

export interface TrafficAnalyticsResponse {
  period: { start: string; end: string }
  totals: TrafficMetric
  summary: TrafficSummary
  by_platform: Record<string, TrafficMetric>
  by_traffic_type: Record<string, TrafficMetric>
  new_customers: TrafficNewCustomers
}

/**
 * The channels organic is split into on /traffic — `ORGANIC_CHANNELS` in
 * `core/utm_classify.py`, decided from the stored tags at read time.
 */
export type OrganicChannelKey =
  | 'instagram_direct'
  | 'instagram_site'
  | 'instagram_stories'
  | 'telegram'
  | 'offline_store'
  | 'email_campaigns'
  | 'email_flows'
  | 'google_organic'
  | 'ai'
  | 'facebook'
  | 'tiktok'
  | 'other'

/**
 * One row inside a channel, in GA4's traffic-acquisition shape: source /
 * medium, then campaign and content. Source and medium are lower-cased;
 * campaign and content are as written. All four empty is an order with no
 * UTM tags at all — a manager's order in Direct or Telegram.
 */
export interface OrganicChannelDetail {
  source: string
  medium: string
  campaign: string
  content: string
  orders: number
  revenue: number
}

export interface OrganicChannel extends TrafficMetric {
  channel: OrganicChannelKey
  /** People whose first order ever came through this channel in the period. */
  new_customers: number
  /** The period of equal length just before. */
  previous: TrafficMetric
  /** The head of the list by revenue; `details_total` says how many rows there were. */
  details: OrganicChannelDetail[]
  details_total: number
}

export interface TrafficOrganicResponse {
  period: { start: string; end: string }
  previous_period: { start: string; end: string }
  totals: TrafficMetric & { new_customers: number }
  previous_totals: TrafficMetric
  /** By revenue, a channel that sold only in the previous period included. */
  channels: OrganicChannel[]
}

/** Orders, revenue and the people behind them; people do not add up across rows. */
export interface PixelOnlyBucket extends TrafficMetric {
  buyers: number
}

/**
 * Where a pixel-only buyer's very first order came from. `group` is that
 * order's traffic type folded the way the tab folds it: `organic` (channel is
 * an `OrganicChannelKey`), `paid` (channel is the tab's platform), or
 * `manager`, `pixel_only`, `unknown` (channel `opencart`, `exhibition` or
 * `unknown`).
 */
export interface PixelOnlyFirstChannel extends PixelOnlyBucket {
  group: 'organic' | 'paid' | 'manager' | 'pixel_only' | 'unknown'
  channel: string
  /** Of `buyers`, those whose pixel order is on their first day. */
  new_buyers: number
}

export interface TrafficPixelOnlyResponse {
  period: { start: string; end: string }
  totals: PixelOnlyBucket
  new: PixelOnlyBucket
  returning: PixelOnlyBucket
  first_channels: PixelOnlyFirstChannel[]
}

/** The site's purchase funnel from GA4 (`/api/traffic/funnel`): people per step. */
export type FunnelStep = 'entered' | 'viewed_product' | 'added_to_cart' | 'began_checkout' | 'purchased'
export type FunnelCounts = Record<FunnelStep, number>
export type FunnelWindow = 'current' | 'previous' | 'year_ago'
export type FunnelTrafficType = 'cold' | 'warm' | 'other'

export interface FunnelRow extends Record<FunnelWindow, FunnelCounts> {
  key: string
  type?: FunnelTrafficType
}

export interface TrafficFunnelResponse {
  periods: Record<FunnelWindow, { start: string; end: string }>
  /** The first day GA4 still holds funnel data for (it keeps 14 months). */
  earliest: string
  steps: FunnelStep[]
  total: Record<FunnelWindow, FunnelCounts>
  by_type: FunnelRow[]
  by_channel: FunnelRow[]
  by_device: FunnelRow[]
  /** Whose visits these are: Ukraine with the visitors GA4 could not place, or every country. */
  country: 'ua' | 'all'
  stale: boolean
  fetched_at: string
}

export interface TrafficTrendDay {
  date: string
  paid_orders: number
  paid_revenue: number
  organic_orders: number
  organic_revenue: number
  other_orders: number
  other_revenue: number
}

export interface TrafficTrendResponse {
  trend: TrafficTrendDay[]
}

export interface TrafficEvidence {
  field: string
  value: string
  reason?: string
}

export interface TrafficTransaction {
  id: number
  date: string
  amount: number
  source: string
  traffic_type: string
  platform: string
  evidence: TrafficEvidence[]
}

export interface TrafficTransactionsResponse {
  transactions: TrafficTransaction[]
  total: number
  limit: number
  offset: number
}

export interface UtmCampaignRow {
  campaign: string
  utm_source: string | null
  platform: string
  traffic_type: string
  orders: number
  revenue: number
}

export interface UtmCampaignsResponse {
  campaigns: UtmCampaignRow[]
  total: number
  limit: number
  offset: number
}

// ─── ROAS / Ad Spend Types ──────────────────────────────────────────────────

export interface PlatformROAS {
  paid_revenue: number
  spend: number
  roas: number | null
}

export type BonusTier = 'plus_30' | 'plus_20' | 'plus_10' | 'base' | 'none'

export interface TrafficROASResponse {
  blended: { revenue: number; spend: number; roas: number | null }
  by_platform: Record<string, PlatformROAS>
  /** A key, not a label — and `null` when there was no spend to divide by. */
  bonus_tier: BonusTier | null
  has_spend_data: boolean
}

export interface CreateExpenseRequest {
  expense_date: string
  category: string
  expense_type: string
  amount: number
  currency?: string
  note?: string
  platform?: string
}

export interface CreateExpenseResponse {
  id: number
  expense_date: string
  category: string
  expense_type: string
  amount: number
  currency: string
  note: string | null
  created_at: string
  platform: string | null
}

export interface DeleteExpenseResponse {
  success: boolean
  id: number
}

// ─── Report Types ────────────────────────────────────────────────────────────

export interface ReportSourceRow {
  source_id: number
  source_name: string
  orders_count: number
  products_sold: number
  revenue: number
  avg_check: number
  returns_count: number
  return_rate: number
}

export interface ReportSummaryResponse {
  sources: ReportSourceRow[]
  totals: {
    orders_count: number
    products_sold: number
    revenue: number
    avg_check: number
    returns_count: number
    return_rate: number
  }
}

export interface ReportTopProduct {
  rank: number
  product_name: string
  sku: string
  quantity: number
  percentage: number
  revenue: number
  orders_count: number
}

export type ReportTopProductsResponse = ReportTopProduct[]

// ─── Product Intelligence ────────────────────────────────────────────────────

export interface BasketSummaryResponse {
  avgBasketSize: number
  multiItemPct: number
  multiItemOrders: number
  totalOrders: number
  aovUplift: number
  multiAov: number
  singleAov: number
  topPair: string
  topPairCount: number
}

export interface ProductPair {
  productA: { id: number | null; name: string; orders: number }
  productB: { id: number | null; name: string; orders: number }
  coOccurrence: number
  support: number
  confidenceAtoB: number
  confidenceBtoA: number
  lift: number
  totalOrders: number
}

export interface BasketBucket {
  bucket: string
  orders: number
  revenue: number
  aov: number
}

export interface CategoryCombo {
  categoryA: string
  categoryB: string
  coOccurrence: number
}

export interface BrandAffinityPair {
  brandA: string
  brandB: string
  coOccurrence: number
  productPairs: number
}

// ─── Margin Analysis Types ──────────────────────────────────────────────────

export interface MarginOverviewResponse {
  total_revenue: number
  costed_revenue: number
  cogs: number
  profit: number
  margin_pct: number
  coverage_pct: number
  skus_with_cost: number
  total_skus: number
  total_units: number
}

export interface MarginByBrandItem {
  brand: string
  total_units: number
  total_revenue: number
  costed_units: number
  costed_revenue: number
  cogs: number
  profit: number
  margin_pct: number | null
  coverage_pct: number
}

export interface MarginByCategoryItem {
  category: string
  total_units: number
  total_revenue: number
  costed_revenue: number
  cogs: number
  profit: number
  margin_pct: number | null
  coverage_pct: number
  rev_share_pct: number
}

export interface MarginTrendItem {
  month: string
  revenue: number
  cogs: number
  profit: number
  margin_pct: number
  total_revenue: number
  coverage_pct: number
}

export interface MarginBrandCategoryItem {
  brand: string
  category: string
  total_units: number
  total_revenue: number
  costed_revenue: number
  cogs: number
  profit: number
  margin_pct: number | null
  coverage_pct: number
}

export interface MarginAlertItem {
  brand: string
  total_units: number
  total_revenue: number
  costed_revenue: number
  cogs: number
  profit: number
  margin_pct: number
  margin_floor: number
  impact: number
}

// ─── Stock margin: every offer in stock (/api/stock-margin, admins only) ─────
// The server decides every figure (core/stock_margin.py). Ratios are fractions
// (0.25, not 25), money is hryvnia, and null means "no data", never zero.

export type StockMarginKind = 'goods' | 'certificate' | 'promo'

export type StockMarginFlag =
  | 'no_price'
  | 'no_cost'
  | 'cost_over_price'
  | 'high_margin'
  | 'sold_below_cost'
  | 'only_free'
  | 'slow'
  | 'reserved'

export interface StockMarginItem {
  offer_id: number
  product_id: number | null
  sku: string
  name: string
  brand: string | null
  category: string | null
  root_category: string | null
  kind: StockMarginKind
  quantity: number
  reserve: number
  available: number
  price: number | null
  cost: number | null
  /** Goods with a sale and a purchase price: the only rows with a margin. */
  costed: boolean
  margin: number | null
  markup: number | null
  unit_profit: number | null
  retail_value: number | null
  cost_value: number | null
  profit: number | null
  /** Retail, returns excluded, the last `window_days`. */
  units_90d: number
  revenue_90d: number
  avg_price_90d: number | null
  discount_90d: number | null
  realized_margin_90d: number | null
  /** What left the stock in the same days through every channel. */
  moved_90d: number
  days_of_supply: number | null
  slow: boolean
  last_sale_date: string | null
  flags: StockMarginFlag[]
}

export interface StockMarginBucket {
  /** Lower edge, included; null is open. */
  from: number | null
  /** Upper edge, excluded; null is open. */
  to: number | null
  count: number
}

export interface StockMarginGoods {
  positions: number
  costed: number
  reserved: number
  retail_all: number
  retail: number
  cost: number
  profit: number
  margin: number | null
  markup: number | null
  median_margin: number | null
  sold: number
  revenue_90d: number
  list_90d: number
  cogs_90d: number
  discount_90d: number | null
  list_margin_90d: number | null
  realized_margin_90d: number | null
  slow: number
  slow_profit: number
  problem_items: number
  problems: Partial<Record<StockMarginFlag, number>>
  buckets: StockMarginBucket[]
}

export interface StockMarginExcluded {
  positions: number
  available: number
  retail_value: number
}

export interface StockMarginResponse {
  snapshot_at: string | null
  window_days: number
  thresholds: { low_margin: number; high_margin: number; slow_days: number }
  goods: StockMarginGoods
  excluded: { certificate: StockMarginExcluded; promo: StockMarginExcluded }
  items: StockMarginItem[]
}

export interface MomentumProduct {
  productId: number | null
  productName: string
  currentRevenue: number
  prevRevenue: number
  currentQty: number
  prevQty: number
  growthPct: number
}

export interface ProductMomentumResponse {
  gainers: MomentumProduct[]
  losers: MomentumProduct[]
}

// ─── Marketing Report ──────────────────────────────────────────────────────

export interface MarketingMonthStats {
  revenue: number
  orders: number
  avg_check: number
  customers: number
  new_customers: number
  returning_customers: number
  return_rate: number
}

export interface MarketingBrandRow {
  brand: string
  revenue: number
  orders: number
  avg_check: number
  share_pct: number
}

export interface MarketingSourceRow {
  source_name: string
  orders: number
  revenue: number
  orders_pct: number
  revenue_pct: number
}

export interface MarketingReportResponse {
  start_date: string
  end_date: string
  // All four dates and both periods are null when the period has nothing
  // before it (`all_time`, `core/filters.has_comparison`).
  prev_start_date: string | null
  prev_end_date: string | null
  yoy_start_date: string | null
  yoy_end_date: string | null
  general_sales: {
    current: MarketingMonthStats
    previous: MarketingMonthStats | null
    year_ago: MarketingMonthStats | null
    monthly_goal: number | null
  }
  brands: MarketingBrandRow[]
  sources: MarketingSourceRow[]
  /** Set when a brand or category narrowed every section to its lines. */
  product_filter: { category_id: number | null; brand: string | null } | null
}

// ─── SMS Campaigns ───────────────────────────────────────────────────────────

export type SmsLtvBasis = 'revenue' | 'margin'
/** 'ALL' is the single arm a filtered audience produces. */
export type SmsTier = 'VIP' | 'CORE' | 'REACTIVATION' | 'ALL'
/** How the audience is split into arms: three value tiers, or one group. */
export type SmsGrouping = 'rfm' | 'single'

/**
 * The audience, as the wizard holds it.
 *
 * Everything is optional and an unset field is not a filter — an empty object
 * selects what the tier rules alone selected before filters existed. Sent as
 * flat query parameters, and saved verbatim as a preset.
 */
export interface SmsAudienceFilters {
  recencyMin?: number | null
  recencyMax?: number | null
  ordersMin?: number | null
  ordersMax?: number | null
  ltvMin?: number | null
  ltvMax?: number | null
  aovMin?: number | null
  aovMax?: number | null
  firstOrderFrom?: string | null
  firstOrderTo?: string | null
  cities?: string[]
  /**
   * Inferred gender: 'f', 'm', or both. Aggregate, not content — it describes
   * the person, not anything they bought.
   *
   * About 1.4% of buyers carry no verdict at all, and NULL never satisfies the
   * server's `IN` clause, so a gendered audience can never reach somebody
   * nobody could classify. That is deliberate: a message addressing a customer
   * as a woman must not go to a row the classifier refused.
   */
  genders?: Array<'f' | 'm'>
  /**
   * How far to trust the inference: 'certain' (patronymic only), 'high'
   * (adds the name dictionary) or 'medium' (everything decided).
   *
   * Worth setting for a campaign that spends money. Measured on the gold set,
   * every false male the classifier produces comes from one layer, and that
   * layer is the only one emitting 'medium'.
   */
  genderMinConfidence?: 'certain' | 'high' | 'medium' | null
  brands?: string[]
  categoryIds?: number[]
  sourceIds?: number[]
  promocodeUsed?: string | null
  boughtWithinDays?: number | null
  /**
   * Orders in a period: between `periodOrdersMin` and `periodOrdersMax`
   * orders (at least 1 when neither is set) dated `periodFrom`..`periodTo`
   * (both inclusive, either may be open), or within the last `periodDays`
   * days — dates or days, never both. `ordersMin` counts the whole history;
   * this counts only the period, which is the only way to say "two purchases
   * this year". `periodOrdersMax: 0` is "bought, but not in the period".
   */
  periodOrdersMin?: number | null
  periodOrdersMax?: number | null
  periodFrom?: string | null
  periodTo?: string | null
  periodDays?: number | null
}

/**
 * One group of an audience: its own window and its own filters, ANDed.
 *
 * A customer is in the audience if they match ANY group. A group's window is
 * its own — the base window everyone is read in is the widest of them — so a
 * narrow group never cuts a wide one short.
 */
export interface SmsAudienceGroup {
  /** Nobody whose last order is older than this is in this group. */
  maxRecencyDays: number
  filters: SmsAudienceFilters
}

/** What one group contributes to the audience, as the server counted it. */
export interface SmsAudienceGroupShare {
  /** 1-based, in the order the groups were sent. */
  group: number
  /** Customers its own conditions matched, before phone, opt-out, level and
   *  one-SMS-per-phone. Zero says this group is the one that selects nobody. */
  matched: number
  /** People in the audience who are in this group. Overlaps: someone in two
   *  groups counts in both, so these add up to more than the total. */
  recipients: number
  /** In this group and in no other — what this group alone adds. */
  onlyHere: number
}

/**
 * The cut-offs that assign a customer to a value tier.
 *
 * They are conditions in their own right, not decoration: the cascade runs
 * VIP → Core → Reactivation and whoever matches none of them is dropped from
 * the audience entirely. Unset means the server's defaults for the chosen
 * basis (margin 5 500 / 2 750, revenue 10 000 / 5 000).
 */
export interface SmsTierRules {
  vipLtv?: number | null
  coreLtv?: number | null
  coreMinOrders?: number | null
  reactivationMaxRecency?: number | null
}

/**
 * One exclusion rule as the server reads it: an entry of the `exclude` query
 * parameter, a JSON array of at most three. A phone number that matches ANY
 * rule gets no SMS — it is in neither the target arm nor the control.
 *
 * `bought` counts a purchase on any sales type and any active source, never a
 * return or a cancellation; its period and its content are asked of ONE order
 * line, as a group's "bought" is. `sms` is a message the gateway took for a
 * target member of a sent campaign, in the last `days` days or in `campaign`.
 * Snake case, because this is the server's shape and nothing else.
 */
export type SmsExcludeRule =
  | {
      kind: 'bought'
      /** `today − order_date <= N` in Kyiv; never beside the dates. */
      period_days?: number
      /** Inclusive; either end may be left out, not both. */
      period_from?: string
      period_to?: string
      brands?: string[]
      category_ids?: number[]
      promocode?: string
      source_ids?: number[]
    }
  | { kind: 'sms'; days: number }
  | { kind: 'sms'; campaign: string }

/** A rule as the server validated it, with the dates it resolved to — what a
 *  frozen campaign states it used. */
export type SmsExcludeRuleResolved = SmsExcludeRule & {
  /** `bought`: the period as dates (null for an open end); `sms` of the last
   *  N days: the first day it reaches; `sms` of a campaign: when it went out. */
  resolved?: {
    from?: string | null; to?: string | null; since?: string | null; sentAt?: string | null
  }
}

/** What one exclusion rule does to the audience, counted in phone numbers. */
export interface SmsExclusionShare {
  /** The rule, 1-based, in the order the rules were sent. */
  rule: number
  /** Numbers in the whole base that match it. */
  matched: number
  /** Numbers of this audience (after one SMS per phone) it removes. */
  removed: number
  /** Of those, how many were in the target arm: SMS that will not be sent. */
  removedTarget: number
  /** Removed by this rule and by no other. */
  onlyHere: number
}

/**
 * The whole audience definition: how it is split, ranked, and narrowed.
 *
 * `groups` is who it is for — one or more groups, ORed. Everything else is
 * common to the campaign and applies to the union: the value level, the
 * basis, the split and the control group.
 */
export interface SmsAudienceCriteria {
  grouping: SmsGrouping
  ltvBasis: SmsLtvBasis
  holdoutPct: number
  tiers: SmsTier[]
  tierRules: SmsTierRules
  /** 1..MAX_AUDIENCE_GROUPS. The first is what the audience was before groups. */
  groups: SmsAudienceGroup[]
  /** Who is taken out of the union, by phone number. Absent is nobody, and
   *  then the query string is exactly the one sent before exclusions. */
  exclude?: SmsExcludeRule[]
}

/** A saved audience. Built-ins ship with the page and cannot be edited. */
export interface SmsAudiencePreset {
  name: string
  criteria: Partial<SmsAudienceCriteria> & Record<string, unknown>
  createdBy: number | null
  createdAt: string | null
  updatedAt: string | null
  builtin: boolean
}

export interface SmsAudiencePresetsResponse {
  presets: SmsAudiencePreset[]
}

export interface SmsSegment {
  tier: SmsTier
  total: number
  target: number
  holdout: number
  totalLtv: number
  avgLtv: number
  totalRevenue: number
  totalMargin: number
  marginPct: number | null
  avgOrders: number
  avgRecencyDays: number
}

/** One rule in the selection, and how many customers were still in after it. */
export type SmsFunnelStage =
  | 'customers'
  | 'inWindow'
  | 'filtered'
  | 'tiered'
  | 'phone'
  | 'subscribed'
  // Numbers the gateway rejected in two campaigns are left out — not an
  // opt-out, nobody asked; the operator keeps refusing the number.
  | 'reachable'
  | 'uniquePhone'
  // The numbers left once the exclusions took theirs out — only when the
  // audience has exclusions, right after `uniquePhone`.
  | 'notExcluded'
  // A follow-up's roster: the first campaign's target arm, and those of them
  // the gateway accepted; then `subscribed` and `reachable`, as above, and
  // last whoever has not bought since the first campaign went out.
  | 'rootTarget'
  | 'accepted'
  | 'notBought'

export interface SmsFunnelStep {
  stage: SmsFunnelStage
  remaining: number
}

export interface SmsSegmentsResponse {
  campaign: string
  salesType: string
  ltvBasis: SmsLtvBasis
  criteria: {
    maxRecencyDays: number
    ltvBasis: SmsLtvBasis
    vipLtv: number
    coreLtv: number
    coreMinOrders: number
    reactivationMaxRecency: number
    holdoutPct: number
    /** Absent on responses from before audience filters shipped. */
    grouping?: SmsGrouping
    /** The first group's filters, kept for readers from before groups. */
    filters?: Record<string, unknown>
    /** Every group, in the store's field names. Absent before groups shipped. */
    groups?: Array<{ maxRecencyDays: number; filters: Record<string, unknown> }>
    /** The exclusions as the server validated them, each with the dates it
     *  resolved to. Only when the audience has exclusions. */
    exclude?: SmsExcludeRuleResolved[]
  }
  grouping?: SmsGrouping
  /** Each group's share of the audience. Absent on a follow-up's roster. */
  groups?: SmsAudienceGroupShare[]
  /** What each exclusion rule removes, one per rule sent, in order. Only when
   *  the audience has exclusions; `totals`, `segments` and each group's
   *  `recipients` are then counted after them. */
  exclusions?: SmsExclusionShare[]
  /** Set when this is a follow-up's roster — the campaign it follows. Its
   *  `criteria` then carry no thresholds: the people are that campaign's. */
  followUpOf?: string | null
  funnel: SmsFunnelStep[]
  segments: SmsSegment[]
  totals: { customers: number; target: number; holdout: number }
  truncated: boolean
}

export interface SmsCampaignSummary {
  campaign: string
  ltvBasis: SmsLtvBasis
  salesType: string
  holdoutPct: number
  promocode: string | null
  exportedAt: string | null
  sentAt: string | null
  notes: string | null
  members: number
  target: number
  holdout: number
  /** The audience as frozen, in the shape the store recorded it. */
  criteria?: Record<string, unknown>
  /** What went out, and what it cost. Null on campaigns sent before these
   *  were recorded — the page must then say nothing rather than guess. */
  messageText?: string | null
  messageParts?: number | null
  recipientsSent?: number | null
  pricePerPart?: number | null
  costTotal?: number | null
  delivered?: number | null
  undelivered?: number | null
  /** The campaign this one follows up — the same people, a second message,
   *  measured on that campaign's control. Null for a campaign of its own. */
  followUpOf?: string | null
}

export interface SmsCampaignsResponse {
  campaigns: SmsCampaignSummary[]
}

/** What creating a campaign returns: the roster is frozen at this moment. */
export interface SmsCreateCampaignResponse {
  campaign: string
  frozen: { campaign: string; frozen: boolean }
  segments: SmsSegment[]
  totals: { customers: number; target: number; holdout: number }
  funnel: SmsFunnelStep[]
}

export interface SmsGroupStats {
  contacts: number
  converted: number
  orders: number
  revenue: number
  margin: number
  promoOrders: number
  delivered: number
  undelivered: number
  /** Never handed to the gateway — counted in the arm but never treated. */
  notSent: number
}

export interface SmsComparison {
  conversionTarget: number
  conversionHoldout: number
  liftPp: number
  liftRelativePct: number | null
  /** [low, high] of the 95% interval, in percentage points. */
  ci95Pp: [number, number]
  pValue: number
  /** False whenever the interval spans zero, or an arm is below `minEvents`. */
  significant: boolean
  /** Both arms have enough purchases for a verdict to mean anything.
   *  False separates "too early to say" from the far stronger "no effect". */
  verdictReady: boolean
  eventsTarget: number
  eventsHoldout: number
  minEvents: number
  incrementalRevenuePerContact: number
  incrementalMarginPerContact: number
  incrementalRevenueTotal: number
  incrementalMarginTotal: number
}

export interface SmsResultSegment {
  tier: SmsTier
  target: SmsGroupStats
  holdout: SmsGroupStats
  comparison: SmsComparison | null
}

export interface SmsCampaignResultsResponse {
  campaign: string
  sentAt: string
  windowDays: number
  ltvBasis: SmsLtvBasis
  holdoutPct: number
  promocode: string | null
  /** What the send was billed. Null for campaigns sent before costs were
   *  recorded — the page must then say nothing rather than guess. */
  costTotal: number | null
  segments: SmsResultSegment[]
  overall: {
    target: SmsGroupStats
    holdout: SmsGroupStats
    comparison: SmsComparison | null
  }
  /** Set on a follow-up: it has no control, and is read on this campaign. */
  followUpOf?: string | null
  /** Follow-ups sent to this campaign's people, whose second message is
   *  inside this campaign's lift. */
  followUps?: SmsFollowUpRef[]
}

/** A follow-up, as the campaign it follows lists it. */
export interface SmsFollowUpRef {
  campaign: string
  sentAt: string | null
  /** Accepted by the gateway once sent; the roster before that. */
  recipients: number
}

export interface SmsSendResult {
  campaign: string
  channel: SmsChannel
  accepted: number
  stoplisted: number
  failed: number
  /** Recipients a failed batch never reached. The campaign is stamped sent
   *  regardless, so these cannot be retried without messaging others twice. */
  unsent: number
  partialError: string | null
}

/** How far a campaign's send has got, read off its roster. The send writes
 *  each batch's answer as it lands, so this moves while the send runs. Counts
 *  only: no name or number is in it. */
export interface SmsSendProgress {
  campaign: string
  total: number
  /** Answered for, one way or another: what the progress bar fills to. */
  done: number
  pending: number
  accepted: number
  stoplisted: number
  failed: number
  /** A batch that went up with no answer back: the gateway may have sent it. */
  uncertain: number
  notSent: number
  sentAt: string | null
  /** Recipients per request to the gateway: what "batch N of M" counts in. */
  batchSize?: number
}

/** Viber is registered separately from SMS, so availability differs. */
export interface SmsChannelsResponse {
  sms: boolean
  viber: boolean
  smsSender: string | null
  viberSender: string | null
  /** Gateway tariff per message part, in ₴. Absent on older deployments. */
  pricePerPart?: number
  /** The account balance in ₴ — only when asked for (`include_balance`), and
   *  null when the gateway could not say. The send checks it again itself. */
  balance?: number | null
}

export type SmsChannel = 'sms' | 'viber_sms'

/** The Viber half of a send: same words, plus a button an SMS cannot have. */
export interface SmsViberOptions {
  viberText?: string
  buttonCaption?: string
  buttonUrl?: string
}

/** One rehearsal send: the gateway's answer for a single number. */
export interface SmsTestSendResult {
  phone: string
  channel: SmsChannel
  accepted: boolean
  stoplisted: boolean
  messageId: string | null
  code: number
  status: string
  cost: {
    encoding: 'gsm7' | 'ucs2'
    characters: number
    parts: number
  }
}

// ─── Promotions calendar (phase 1) ───────────────────────────────────────────
// `/api/promotions`. A promotion is recorded before it starts, and every save
// is a new version: the forecast's later test asks what was known on the
// morning of a day, so an edit never overwrites what was known before it.

export type PromotionKind = 'black_friday' | 'other'
export type PromotionScope = 'store' | 'brands' | 'categories'
export type PromotionChannel = 'sms' | 'instagram' | 'telegram' | 'site'
export type PromotionStatus = 'planned' | 'cancelled'
/** How a version was entered: the form, or the form prefilled from an SMS campaign. */
/** `sms_auto`: made by the server when a campaign was sent; unconfirmed. A request may carry only the first two. */
export type PromotionSource = 'form' | 'form_from_sms' | 'sms_auto'
export type PromotionInSource = Exclude<PromotionSource, 'sms_auto'>

/** What a person enters about a promotion. */
export interface PromotionFields {
  name: string
  /** Kyiv dates, `YYYY-MM-DD`, both included. */
  starts_on: string
  ends_on: string
  /** `HH:MM`, only when it does not start in the morning. */
  start_time: string | null
  kind: PromotionKind
  /** Up to how many percent; null when not said. */
  discount_pct: number | null
  scope: PromotionScope
  /** Brand or category names; `[]` for the whole store. */
  scope_items: string[]
  channels: PromotionChannel[]
  /** The SMS campaign it came from, by name. */
  sms_campaign: string | null
  note: string | null
}

/** A promotion as it stands: its latest version. */
export interface Promotion extends PromotionFields {
  id: number
  version: number
  status: PromotionStatus
  /** Version 1's `recorded_at`, Kyiv ISO. */
  created_at: string
  /** This version's `recorded_at`, Kyiv ISO. */
  updated_at: string
  source: PromotionSource
}

export interface PromotionsResponse {
  promotions: Promotion[]
}

/**
 * One saved state of a promotion. Who saved it is not said — only whether it
 * was the reader (`recorded_by_me`): the history needs neither ids nor names.
 */
export interface PromotionVersion extends PromotionFields {
  id?: number
  version: number
  status: PromotionStatus
  source: PromotionSource
  recorded_at: string
  recorded_by_me: boolean
}

/** Newest first. */
export interface PromotionVersionsResponse {
  versions: PromotionVersion[]
}

/** The body of `POST /api/promotions` and `PUT /api/promotions/{id}`. */
export interface PromotionIn {
  name: string
  starts_on: string
  ends_on: string
  start_time?: string | null
  kind: PromotionKind
  discount_pct?: number | null
  scope: PromotionScope
  scope_items?: string[]
  channels?: PromotionChannel[]
  sms_campaign?: string | null
  note?: string | null
  source?: PromotionInSource
}

// ─── Telegram bot activity ───────────────────────────────────────────────────
// The customer bot's own readout (ks-tg-bot, `activity_report`), passed through
// by /api/tg-bot/activity. Days are Kyiv days; the admins are not counted.

export interface TgBotActivityDay {
  day: string
  active: number
  new: number
  registered: number
}

export interface TgBotActivityWeek {
  /** The Monday the week starts on; the current week is partial. */
  week: string
  active: number
  new: number
  returning: number
}

/** One button, command or kind of message, over the window (bot/taps.py). */
export interface TgBotTapRow {
  what: string
  label: string
  presses: number
  people: number
  /** Visits that ended on this press: nothing pressed for `session_gap_minutes` after. */
  session_exits: number
  /** People whose last press this was and who have done nothing for `silence_days`. */
  left_after: number
}

export interface TgBotEntryStep {
  key: 'started' | 'touched_share' | 'registered' | 'acted' | 'came_back'
  people: number
}

export interface TgBotActivityResponse {
  version: number
  generated_at: string
  tz: string
  days: number
  /** First day the bot's event log has; activity before it was not recorded. */
  log_starts: string | null
  users_total: number
  registered_total: number
  registered_7d: number
  registered_prev_7d: number
  wau_days: number
  wau: number
  mau_days: number
  mau: number
  /** 100 × WAU / MAU, null while MAU is too small to divide. */
  stickiness: number | null
  activation_days: number
  activation_cohort_days: number
  activation_cohort: number
  activation_registered: number
  /** Percent, null while the cohort is too small. */
  activation: number | null
  daily: TgBotActivityDay[]
  weekly: TgBotActivityWeek[]
  /** First day presses were recorded in the window; null before the tap journal shipped. */
  taps_since: string | null
  silence_days: number
  session_gap_minutes: number
  left_total: number
  taps: TgBotTapRow[]
  entry: TgBotEntryStep[]
  /** Set by this server: true when the bot could not be asked and this is the last good answer. */
  stale: boolean
  fetched_at: string
}

// ─── Financial overview (/financial, admins only) ───────────────────────────
//
// `GET /api/financial/overview?months=13`. Money is whole hryvnia, euros whole
// euros; `null` is "not known", never zero. A hidden amount (a team type with
// one or two entries in its month) is `null` beside `hidden: true`, and its sum
// is inside its group's total and nowhere else.

/** The rows of the bridge and the groups table, in this order. */
export type FinancialGroup = 'internal' | 'delivery' | 'team' | 'ads' | 'store' | 'other' | 'writeoffs'

/** The group of one journal type: one of the five journal groups, a line
 *  below the remainder, or a payment for goods (the stock block's). */
export type FinancialTypeGroup =
  | 'delivery' | 'team' | 'ads' | 'store' | 'other'
  | 'taxes' | 'investments' | 'suppliers'

/** Why a closed month has no remainder; `partial` is the month still running. */
export type FinancialIncompleteReason = 'partial' | 'no_salaries' | 'low_salaries'

export type FinancialImportKey = 'journal' | 'stock' | 'bank'

export interface FinancialImport {
  /** The last successful read, UTC ISO; null if none ever succeeded. */
  last_ok_at: string | null
  failing: boolean
}

export interface FinancialMappingEntry {
  type_id: number
  /** KeyCRM's name for it; null for an id the journal holds and the
   *  dictionary does not. */
  name: string | null
  group: FinancialTypeGroup
}

export interface FinancialTypeRow {
  /** `order_delivery` (the orders' own delivery costs) or `t<type_id>`. */
  key: string
  type_id: number | null
  name: string | null
  group: FinancialTypeGroup
  amount: number | null
  /** The month before, by that month's hiding rule. */
  prev_amount: number | null
  hidden: boolean
  /** Nothing this month where the month before had something; never in the running month. */
  missing: boolean
  last_month: string | null
  last_amount: number | null
}

export interface FinancialStock {
  arrived: number | null
  /** The share of `arrived` valued at today's purchase price rather than a document's, 0..1. */
  arrived_estimated_share: number | null
  sold: number | null
  written_off: number | null
  on_hand_end: number | null
  on_hand_change: number | null
  paid_to_suppliers: number | null
}

export interface FinancialBank {
  inflow: number | null
  outflow: number | null
  net: number | null
  outflow_linked: number | null
  outflow_unlinked: number | null
  eur_inflow: number | null
  eur_outflow: number | null
}

export interface FinancialMonth {
  /** `YYYY-MM`. */
  month: string
  partial: boolean
  complete: boolean
  incomplete_reason: FinancialIncompleteReason | null
  revenue: number | null
  /** Cost of goods sold, internal shipments left out. */
  cogs: number | null
  expenses: number | null
  groups: Record<FinancialGroup, number | null>
  /** Only for a complete month with every input known. */
  remainder: number | null
  taxes: number | null
  investments: number | null
  after_taxes: number | null
  types: FinancialTypeRow[]
  stock: FinancialStock
  bank: FinancialBank
}

export interface FinancialOverviewResponse {
  /** Today in Kyiv, `YYYY-MM-DD`. */
  as_of: string
  /** Calendar months, ascending; the last is the one still running. */
  months: string[]
  partial_month: string
  groups: FinancialGroup[]
  /** The last day each source holds data for, `YYYY-MM-DD`. */
  freshness: {
    revenue: string | null
    journal: string | null
    stock: string | null
    bank: string | null
  }
  imports: Record<FinancialImportKey, FinancialImport>
  mapping: FinancialMappingEntry[]
  by_month: FinancialMonth[]
}
