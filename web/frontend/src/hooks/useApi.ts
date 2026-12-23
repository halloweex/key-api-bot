import { useQuery, useQueries, useMutation, useQueryClient } from '@tanstack/react-query'
import { api, ApiError } from '../api/client'
import { useQueryParams, useFilterStore } from '../store/filterStore'
import type { FilterStore } from '../types/filters'

// Stable selector to prevent unnecessary re-renders
const selectSalesType = (s: FilterStore) => s.salesType
const selectFunnelCountry = (s: FilterStore) => s.funnelCountry
import type {
  SummaryResponse,
  ReturnsResponse,
  RevenueTrendResponse,
  RevenueCustomerSplitResponse,
  SalesBySourceResponse,
  TopProductsResponse,
  ProductPerformanceResponse,
  CustomerInsightsResponse,
  EnhancedCohortRetentionResponse,
  PurchaseTimingResponse,
  CohortLTVResponse,
  AtRiskResponse,
  BrandAnalyticsResponse,
  PromocodeAnalyticsResponse,
  ExpenseSummaryResponse,
  ProfitAnalysisResponse,
  Category,
  Brand,
  Promocode,
  ExpenseType,
  GoalsResponse,
  GoalHistoryResponse,
  SmartGoalsResponse,
  SeasonalityIndex,
  GrowthMetrics,
  GoalForecastResponse,
  StockSummaryResponse,
  InventoryTrendResponse,
  InventoryAnalysisResponse,
  InventoryTurnoverResponse,
  BrandRotationItem,
  SkuRotationItem,
  StockAction,
  RestockAlert,
  RestockResponse,
  WarehouseStocksResponse,
  RestockItem,
  AssortmentMatrixResponse,
  PurchaseStopIn,
  TrafficAnalyticsResponse,
  TrafficOrganicResponse,
  TrafficPixelOnlyResponse,
  TrafficFunnelResponse,
  UtmCampaignsResponse,
  TrafficTrendResponse,
  TrafficTransactionsResponse,
  TrafficROASResponse,
  CreateExpenseRequest,
  ReportSummaryResponse,
  ReportTopProductsResponse,
  BasketSummaryResponse,
  ProductPair,
  BasketBucket,
  CategoryCombo,
  BrandAffinityPair,
  ProductMomentumResponse,
  MarginOverviewResponse,
  MarginByBrandItem,
  MarginByCategoryItem,
  MarginTrendItem,
  MarginBrandCategoryItem,
  MarginAlertItem,
  StockMarginResponse,
  FinancialOverviewResponse,
  SmsSegmentsResponse,
  SmsCampaignsResponse,
  TgBotActivityResponse,
  SmsCampaignResultsResponse,
  SmsSendProgress,
  SmsSendResult,
  SmsTestSendResult,
  SmsChannel,
  SmsChannelsResponse,
  SmsViberOptions,
  SmsAudiencePresetsResponse,
  SmsCreateCampaignResponse,
  MarketingReportResponse,
  Promotion,
  PromotionIn,
  PromotionsResponse,
  PromotionVersionsResponse,
} from '../types/api'

export interface TurnoverParams {
  days?: number
  leadTime?: number
  safetyMultiplier?: number
  bufferDays?: number
  maxAcceptableDays?: number
}

// Query key factory for consistent cache keys
export const queryKeys = {
  // Goals
  goals: (salesType: string) => ['goals', salesType] as const,
  goalHistory: (periodType: string, weeksBack: number, salesType: string) => ['goalHistory', periodType, weeksBack, salesType] as const,
  smartGoals: (salesType: string, year?: number, month?: number) => ['smartGoals', salesType, year, month] as const,
  seasonality: (salesType: string) => ['seasonality', salesType] as const,
  growthMetrics: (salesType: string) => ['growthMetrics', salesType] as const,
  weeklyPatterns: (salesType: string) => ['weeklyPatterns', salesType] as const,
  goalForecast: (year: number, month: number, salesType: string) => ['goalForecast', year, month, salesType] as const,
  // Data
  summary: (params: string) => ['summary', params] as const,
  returns: (params: string) => ['returns', params] as const,
  revenueTrend: (params: string) => ['revenueTrend', params] as const,
  revenueCustomerSplit: (params: string) => ['revenueCustomerSplit', params] as const,
  revenueForecast: (salesType: string) => ['revenueForecast', salesType] as const,
  salesBySource: (params: string) => ['salesBySource', params] as const,
  topProducts: (params: string) => ['topProducts', params] as const,
  productPerformance: (params: string) => ['productPerformance', params] as const,
  customerInsights: (params: string) => ['customerInsights', params] as const,
  cohortRetention: (monthsBack: number, retentionMonths: number, salesType: string, includeRevenue: boolean) =>
    ['cohortRetention', monthsBack, retentionMonths, salesType, includeRevenue] as const,
  purchaseTiming: (monthsBack: number, salesType: string) =>
    ['purchaseTiming', monthsBack, salesType] as const,
  cohortLTV: (monthsBack: number, retentionMonths: number, salesType: string) =>
    ['cohortLTV', monthsBack, retentionMonths, salesType] as const,
  atRiskCustomers: (daysThreshold: number, monthsBack: number, salesType: string) =>
    ['atRiskCustomers', daysThreshold, monthsBack, salesType] as const,
  brandAnalytics: (params: string) => ['brandAnalytics', params] as const,
  promocodeAnalytics: (params: string) => ['promocodeAnalytics', params] as const,
  expenseSummary: (params: string) => ['expenseSummary', params] as const,
  profitAnalysis: (params: string) => ['profitAnalysis', params] as const,
  categories: () => ['categories'] as const,
  childCategories: (parentId: number) => ['categories', parentId, 'children'] as const,
  categoryBreakdown: (parent: string, params: string) => ['categoryBreakdown', parent, params] as const,
  brands: () => ['brands'] as const,
  promocodes: () => ['promocodes'] as const,
  expenseTypes: () => ['expenseTypes'] as const,
  stockSummary: (limit: number) => ['stockSummary', limit] as const,
  inventoryTrend: (days: number, granularity: string) => ['inventoryTrend', days, granularity] as const,
  // V2 inventory analysis
  inventoryAnalysis: () => ['inventoryAnalysis'] as const,
  inventoryTurnover: (params: TurnoverParams) => ['inventoryTurnover', params] as const,
  abcSkus: (abcClass: string) => ['abcSkus', abcClass] as const,
  stockActions: () => ['stockActions'] as const,
  brandRotation: () => ['brandRotation'] as const,
  skuRotation: () => ['skuRotation'] as const,
  restockAlerts: () => ['restockAlerts'] as const,
  restock: () => ['restock'] as const,
  warehouseStocks: () => ['warehouseStocks'] as const,
  assortmentMatrix: () => ['assortmentMatrix'] as const,
  // Traffic analytics
  trafficAnalytics: (params: string) => ['trafficAnalytics', params] as const,
  trafficOrganic: (params: string) => ['trafficOrganic', params] as const,
  trafficPixelOnly: (params: string) => ['trafficPixelOnly', params] as const,
  trafficFunnel: (params: string) => ['trafficFunnel', params] as const,
  trafficTrend: (params: string) => ['trafficTrend', params] as const,
  trafficTransactions: (params: string) => ['trafficTransactions', params] as const,
  trafficROAS: (params: string) => ['trafficROAS', params] as const,
  trafficUtmCampaigns: (params: string) => ['trafficUtmCampaigns', params] as const,
  // Reports
  reportSummary: (params: string) => ['reportSummary', params] as const,
  reportTopProducts: (params: string) => ['reportTopProducts', params] as const,
  reportAllProducts: (params: string) => ['reportAllProducts', params] as const,
  marketingReport: (params: string) => ['marketingReport', params] as const,
  // Product Intelligence
  basketSummary: (params: string) => ['basketSummary', params] as const,
  productPairs: (params: string) => ['productPairs', params] as const,
  basketDistribution: (params: string) => ['basketDistribution', params] as const,
  categoryCombos: (params: string) => ['categoryCombos', params] as const,
  brandAffinity: (params: string) => ['brandAffinity', params] as const,
  productMomentum: (params: string) => ['productMomentum', params] as const,
  // Margin analysis
  marginOverview: (params: string) => ['marginOverview', params] as const,
  marginByBrand: (params: string) => ['marginByBrand', params] as const,
  marginByCategory: (params: string) => ['marginByCategory', params] as const,
  marginTrend: (params: string) => ['marginTrend', params] as const,
  marginBrandCategory: (params: string) => ['marginBrandCategory', params] as const,
  marginAlerts: (params: string) => ['marginAlerts', params] as const,
  stockMargin: () => ['stockMargin'] as const,
  financialOverview: (months: number) => ['financialOverview', months] as const,
  // Promotions calendar: the server's default window, cancelled ones included
  // (the page filters them), and one promotion's versions.
  promotions: () => ['promotions'] as const,
  promotionVersions: (id: number) => ['promotions', id, 'versions'] as const,
  /** Every sales type's forecast: a promotion moves the retail badge's lines. */
  revenueForecastAll: () => ['revenueForecast'] as const,
}

// Cache TTL constants (in milliseconds)
const CACHE_TTL = {
  REALTIME: 2 * 60 * 1000,     // 2 min - summary, revenue, sales (syncs every 60s)
  STANDARD: 5 * 60 * 1000,     // 5 min - products, customers, goals
  STATIC: 10 * 60 * 1000,      // 10 min - categories, brands, expense types
  COMPUTED: 30 * 60 * 1000,    // 30 min - seasonality, growth metrics
}

// ─── Summary ────────────────────────────────────────────────────────────────

export function useSummary() {
  const queryParams = useQueryParams()

  return useQuery<SummaryResponse>({
    queryKey: queryKeys.summary(queryParams),
    queryFn: () => api.getSummary(queryParams),
    staleTime: CACHE_TTL.REALTIME,
  })
}

// ─── Returns ────────────────────────────────────────────────────────────────

export function useReturns(enabled = false) {
  const queryParams = useQueryParams()

  return useQuery<ReturnsResponse>({
    queryKey: queryKeys.returns(queryParams),
    queryFn: () => api.getReturns(queryParams),
    staleTime: CACHE_TTL.REALTIME,
    enabled, // Only fetch when dropdown is open
  })
}

// ─── Revenue ────────────────────────────────────────────────────────────────

export function useRevenueTrend(compareType: string = 'previous_period') {
  const queryParams = useQueryParams()
  const { period, sourceId, categoryId, brand, promocode } = useFilterStore()

  // Append compare_type to query params
  let fullParams = compareType !== 'previous_period'
    ? `${queryParams}&compare_type=${compareType}`
    : queryParams

  // Include forecast for periods that contain future days
  const { endDate } = useFilterStore()
  const hasFutureDates = period === 'custom' && endDate && endDate > new Date().toISOString().split('T')[0]
  const isCurrentPeriod = period === 'month' || period === 'week'
  const wantsForecast = (isCurrentPeriod || hasFutureDates) && !sourceId && !categoryId && !brand && !promocode
  if (wantsForecast) {
    fullParams += '&include_forecast=true'
  }
  // The whole history by day is a thousand bars whose labels repeat every year.
  if (period === 'all_time') {
    fullParams += '&granularity=monthly'
  }

  return useQuery<RevenueTrendResponse>({
    queryKey: [...queryKeys.revenueTrend(queryParams), compareType, wantsForecast],
    queryFn: () => api.getRevenueTrend(fullParams),
    staleTime: CACHE_TTL.REALTIME,
  })
}

/** The trend's sold bars split into returning and new customers' money
 * (`/api/revenue/customer-split`), for the chart's toggle «Постоянные и
 * новые». Asked only while the toggle is on, with the trend's own filters and
 * period, and by month for the whole history as the trend is: the two answers
 * meet point by point. Its own route, so the trend's request and answer stay
 * as they are. */
export function useRevenueCustomerSplit(enabled: boolean) {
  const queryParams = useQueryParams()
  const { period } = useFilterStore()
  const fullParams = period === 'all_time' ? `${queryParams}&granularity=monthly` : queryParams

  return useQuery<RevenueCustomerSplitResponse>({
    queryKey: queryKeys.revenueCustomerSplit(fullParams),
    queryFn: () => api.getRevenueCustomerSplit(fullParams),
    staleTime: CACHE_TTL.REALTIME,
    enabled,
  })
}

// ─── Forecast ──────────────────────────────────────────────────────────────

// `/api/revenue/forecast` is one query under one key: the date picker reads
// how far the forecast reaches, the month's badge its range and Black Friday
// line, and a page that shows both asks once.

export function useMaxForecastDate() {
  const salesType = useFilterStore(selectSalesType)

  const { data } = useQuery({
    queryKey: queryKeys.revenueForecast(salesType),
    queryFn: () => api.getRevenueForecast(salesType),
    staleTime: CACHE_TTL.STATIC,
  })

  return data?.forecast_end ?? data?.month_end ?? null
}

/** The month badge's 80% range and Black Friday line (2026-11-18), and a line
 * per promotion planned for the rest of the month (2026-11-19). The server
 * computes the first two once a day, so the realtime cache is only how soon a
 * new day's are seen; a saved promotion invalidates this query itself. */
export function useMonthForecastOutlook(enabled: boolean) {
  const salesType = useFilterStore(selectSalesType)

  const { data } = useQuery({
    queryKey: queryKeys.revenueForecast(salesType),
    queryFn: () => api.getRevenueForecast(salesType),
    staleTime: CACHE_TTL.REALTIME,
    enabled,
  })

  return {
    monthRange: data?.month_range ?? null,
    blackFriday: data?.black_friday ?? null,
    plannedPromotions: data?.planned_promotions ?? null,
  }
}

// ─── Sales ──────────────────────────────────────────────────────────────────

export function useSalesBySource() {
  const queryParams = useQueryParams()

  return useQuery<SalesBySourceResponse>({
    queryKey: queryKeys.salesBySource(queryParams),
    queryFn: () => api.getSalesBySource(queryParams),
    staleTime: CACHE_TTL.REALTIME,
  })
}

// ─── Products ───────────────────────────────────────────────────────────────

export function useTopProducts() {
  const queryParams = useQueryParams()

  return useQuery<TopProductsResponse>({
    queryKey: queryKeys.topProducts(queryParams),
    queryFn: () => api.getTopProducts(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useProductPerformance() {
  const queryParams = useQueryParams()

  return useQuery<ProductPerformanceResponse>({
    queryKey: queryKeys.productPerformance(queryParams),
    queryFn: () => api.getProductPerformance(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Categories ─────────────────────────────────────────────────────────────

export function useCategories() {
  return useQuery<Category[]>({
    queryKey: queryKeys.categories(),
    queryFn: () => api.getCategories(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useChildCategories(parentId: number | null) {
  return useQuery<Category[]>({
    queryKey: queryKeys.childCategories(parentId!),
    queryFn: () => api.getChildCategories(parentId!),
    enabled: parentId !== null,
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useCategoryBreakdown(parentCategory: string | null) {
  const queryParams = useQueryParams()

  return useQuery({
    queryKey: queryKeys.categoryBreakdown(parentCategory!, queryParams),
    queryFn: () => api.getCategoryBreakdown(parentCategory!, queryParams),
    enabled: parentCategory !== null,
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Customers ──────────────────────────────────────────────────────────────

export function useCustomerInsights() {
  const queryParams = useQueryParams()
  const { period } = useFilterStore()
  // The AOV trend by month for the whole history, as the revenue trend is.
  const fullParams = period === 'all_time' ? `${queryParams}&granularity=monthly` : queryParams

  return useQuery<CustomerInsightsResponse>({
    queryKey: queryKeys.customerInsights(queryParams),
    queryFn: () => api.getCustomerInsights(fullParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useCohortRetention(
  monthsBack = 12,
  retentionMonths = 6,
  includeRevenue = true,
  enabled = true
) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<EnhancedCohortRetentionResponse>({
    queryKey: queryKeys.cohortRetention(monthsBack, retentionMonths, salesType, includeRevenue),
    queryFn: () => api.getCohortRetention(monthsBack, retentionMonths, salesType, includeRevenue),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

export function usePurchaseTiming(monthsBack = 12, enabled = true) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<PurchaseTimingResponse>({
    queryKey: queryKeys.purchaseTiming(monthsBack, salesType),
    queryFn: () => api.getPurchaseTiming(monthsBack, salesType),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

export function useCohortLTV(monthsBack = 12, retentionMonths = 12, enabled = true) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<CohortLTVResponse>({
    queryKey: queryKeys.cohortLTV(monthsBack, retentionMonths, salesType),
    queryFn: () => api.getCohortLTV(monthsBack, retentionMonths, salesType),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

export function useAtRiskCustomers(daysThreshold = 90, monthsBack = 12, enabled = true) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<AtRiskResponse>({
    queryKey: queryKeys.atRiskCustomers(daysThreshold, monthsBack, salesType),
    queryFn: () => api.getAtRiskCustomers(daysThreshold, monthsBack, salesType),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

// ─── Brands ─────────────────────────────────────────────────────────────────

export function useBrands() {
  return useQuery<Brand[]>({
    queryKey: queryKeys.brands(),
    queryFn: () => api.getBrands(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function usePromocodes() {
  return useQuery<Promocode[]>({
    queryKey: queryKeys.promocodes(),
    queryFn: () => api.getPromocodes(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useBrandAnalytics() {
  const queryParams = useQueryParams()

  return useQuery<BrandAnalyticsResponse>({
    queryKey: queryKeys.brandAnalytics(queryParams),
    queryFn: () => api.getBrandAnalytics(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function usePromocodeAnalytics() {
  const queryParams = useQueryParams()

  return useQuery<PromocodeAnalyticsResponse>({
    queryKey: queryKeys.promocodeAnalytics(queryParams),
    queryFn: () => api.getPromocodeAnalytics(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Expenses ───────────────────────────────────────────────────────────────

export function useExpenseTypes() {
  return useQuery<ExpenseType[]>({
    queryKey: queryKeys.expenseTypes(),
    queryFn: () => api.getExpenseTypes(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useExpenseSummary() {
  const queryParams = useQueryParams()

  return useQuery<ExpenseSummaryResponse>({
    queryKey: queryKeys.expenseSummary(queryParams),
    queryFn: () => api.getExpenseSummary(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useProfitAnalysis() {
  const queryParams = useQueryParams()

  return useQuery<ProfitAnalysisResponse>({
    queryKey: queryKeys.profitAnalysis(queryParams),
    queryFn: () => api.getProfitAnalysis(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Goals ─────────────────────────────────────────────────────────────────

export function useGoals() {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<GoalsResponse>({
    queryKey: queryKeys.goals(salesType),
    queryFn: () => api.getGoals(salesType),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useGoalHistory(periodType: string, weeksBack = 4) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<GoalHistoryResponse>({
    queryKey: queryKeys.goalHistory(periodType, weeksBack, salesType),
    queryFn: () => api.getGoalHistory(periodType, weeksBack, salesType),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useSetGoal() {
  const queryClient = useQueryClient()
  const salesType = useFilterStore(selectSalesType)

  return useMutation({
    mutationFn: ({ periodType, amount, growthFactor = 1.10 }: {
      periodType: string
      amount: number
      growthFactor?: number
    }) => api.setGoal(periodType, amount, growthFactor),
    onSuccess: () => {
      // Invalidate goals cache to refetch updated data
      queryClient.invalidateQueries({ queryKey: queryKeys.goals(salesType) })
    },
  })
}

export function useResetGoal() {
  const queryClient = useQueryClient()
  const salesType = useFilterStore(selectSalesType)

  return useMutation({
    mutationFn: (periodType: string) => api.resetGoal(periodType, salesType),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.goals(salesType) })
      queryClient.invalidateQueries({ queryKey: queryKeys.smartGoals(salesType) })
    },
  })
}

// ─── Smart Goals ────────────────────────────────────────────────────────────

export function useSmartGoals(year?: number, month?: number) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<SmartGoalsResponse>({
    queryKey: queryKeys.smartGoals(salesType, year, month),
    queryFn: () => api.getSmartGoals(salesType, year, month),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useSeasonality() {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<Record<number, SeasonalityIndex>>({
    queryKey: queryKeys.seasonality(salesType),
    queryFn: () => api.getSeasonality(salesType),
    staleTime: CACHE_TTL.COMPUTED,
  })
}

export function useGrowthMetrics() {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<GrowthMetrics>({
    queryKey: queryKeys.growthMetrics(salesType),
    queryFn: () => api.getGrowthMetrics(salesType),
    staleTime: CACHE_TTL.COMPUTED,
  })
}

export function useWeeklyPatterns() {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<Record<number, Record<number, number>>>({
    queryKey: queryKeys.weeklyPatterns(salesType),
    queryFn: () => api.getWeeklyPatterns(salesType),
    staleTime: CACHE_TTL.COMPUTED,
  })
}

export function useGoalForecast(year: number, month: number) {
  const salesType = useFilterStore(selectSalesType)

  return useQuery<GoalForecastResponse>({
    queryKey: queryKeys.goalForecast(year, month, salesType),
    queryFn: () => api.getGoalForecast(year, month, salesType),
    staleTime: CACHE_TTL.STATIC,
    enabled: year > 0 && month > 0,
  })
}

export function useRecalculateSeasonality() {
  const queryClient = useQueryClient()
  const salesType = useFilterStore(selectSalesType)

  return useMutation({
    mutationFn: () => api.recalculateSeasonality(salesType),
    onSuccess: () => {
      // Invalidate all goal-related queries
      queryClient.invalidateQueries({ queryKey: queryKeys.goals(salesType) })
      queryClient.invalidateQueries({ queryKey: queryKeys.smartGoals(salesType) })
      queryClient.invalidateQueries({ queryKey: queryKeys.seasonality(salesType) })
      queryClient.invalidateQueries({ queryKey: queryKeys.growthMetrics(salesType) })
      queryClient.invalidateQueries({ queryKey: queryKeys.weeklyPatterns(salesType) })
    },
  })
}

// ─── Stock ───────────────────────────────────────────────────────────────────

export function useStockSummary(limit = 20) {
  return useQuery<StockSummaryResponse>({
    queryKey: queryKeys.stockSummary(limit),
    queryFn: () => api.getStockSummary(limit),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useInventoryTrend(days = 90, granularity: 'daily' | 'monthly' = 'daily') {
  return useQuery<InventoryTrendResponse>({
    queryKey: queryKeys.inventoryTrend(days, granularity),
    queryFn: () => api.getInventoryTrend(days, granularity),
    staleTime: CACHE_TTL.STATIC,
  })
}

// V2 Inventory Analysis (view-based)
export function useInventoryAnalysis() {
  return useQuery<InventoryAnalysisResponse>({
    queryKey: queryKeys.inventoryAnalysis(),
    queryFn: () => api.getInventoryAnalysis(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useStockActions() {
  return useQuery<StockAction[]>({
    queryKey: queryKeys.stockActions(),
    queryFn: () => api.getStockActions(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useBrandRotation() {
  return useQuery<BrandRotationItem[]>({
    queryKey: queryKeys.brandRotation(),
    queryFn: () => api.getBrandRotation(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useSkuRotation() {
  return useQuery<SkuRotationItem[]>({
    queryKey: queryKeys.skuRotation(),
    queryFn: () => api.getSkus(),
    staleTime: CACHE_TTL.STATIC,
  })
}

export function useRestockAlerts() {
  return useQuery<RestockAlert[]>({
    queryKey: queryKeys.restockAlerts(),
    queryFn: () => api.getRestockAlerts(),
    staleTime: CACHE_TTL.STANDARD,
  })
}

/**
 * «Дозаказ»: every product's stock against its pace, and what to order. It
 * takes no header filter: it is the shelf now, not a period. Refetched every
 * ten minutes so a page left open stays close to the hourly stock sync.
 */
export function useRestock() {
  return useQuery<RestockResponse>({
    queryKey: queryKeys.restock(),
    queryFn: () => api.getRestock(),
    staleTime: CACHE_TTL.STANDARD,
    refetchInterval: 10 * 60 * 1000,
  })
}

/** The warehouse and the offline store apart, refetched as «Дозаказ» is. */
export function useWarehouseStocks() {
  return useQuery<WarehouseStocksResponse>({
    queryKey: queryKeys.warehouseStocks(),
    queryFn: () => api.getWarehouseStocks(),
    staleTime: CACHE_TTL.STANDARD,
    refetchInterval: 10 * 60 * 1000,
  })
}

/**
 * The assortment matrix «Дозаказ» draws over its list. The server decides it
 * once a day, so an hour here is plenty. Until the endpoint is served it
 * answers 404, which the client never retries (a 4xx), and the page lists all
 * goods as before.
 */
export function useAssortmentMatrix() {
  return useQuery<AssortmentMatrixResponse>({
    queryKey: queryKeys.assortmentMatrix(),
    queryFn: () => api.getAssortmentMatrix(),
    staleTime: 60 * 60 * 1000,
  })
}

/** «Больше не закупаем» on one row: what is sent, and the row, which the
 *  page's toast names. */
export interface StopPurchaseVariables {
  body: PurchaseStopIn
  item: RestockItem
}

/** «Вернуть» on one row: the mark taken back, and the row. */
export interface RestorePurchaseVariables {
  id: number
  item: RestockItem
}

/** What the page does after a mark is written or taken back: its toast.
 *  Given to `useMutation`, never to `mutate`, as `PromotionWriteEffects`. */
export interface PurchaseStopEffects<TVariables> {
  onSuccess?: (variables: TVariables) => void
  onError?: (error: Error, variables: TVariables) => void
}

/** After either write the list and the matrix are asked again: a mark takes
 *  products out of both (the matrices leave stopped products out). A refusal
 *  invalidates too: the list on screen is the one to correct. */
function usePurchaseStopWrite<TVariables>(
  write: (variables: TVariables) => Promise<unknown>,
  effects: PurchaseStopEffects<TVariables>,
) {
  const queryClient = useQueryClient()
  return useMutation<unknown, Error, TVariables>({
    mutationFn: write,
    onSuccess: (_answer, variables) => effects.onSuccess?.(variables),
    onError: (error, variables) => effects.onError?.(error, variables),
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.restock() })
      void queryClient.invalidateQueries({ queryKey: queryKeys.assortmentMatrix() })
    },
  })
}

/** «Больше не закупаем»: the product alone, or its whole brand. */
export function useStopPurchase(effects: PurchaseStopEffects<StopPurchaseVariables> = {}) {
  return usePurchaseStopWrite<StopPurchaseVariables>(({ body }) => api.stopPurchase(body), effects)
}

/** «Вернуть»: the mark's products are purchased again. */
export function useRestorePurchase(effects: PurchaseStopEffects<RestorePurchaseVariables> = {}) {
  return usePurchaseStopWrite<RestorePurchaseVariables>(({ id }) => api.restorePurchase(id), effects)
}

export function useInventoryTurnover(params: TurnoverParams = {}) {
  return useQuery<InventoryTurnoverResponse>({
    queryKey: queryKeys.inventoryTurnover(params),
    queryFn: () => api.getInventoryTurnover(params),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useAbcSkus(abcClass: string | null) {
  return useQuery<import('../types/api').ABCSkuItem[]>({
    queryKey: queryKeys.abcSkus(abcClass!),
    queryFn: () => api.getAbcSkus(abcClass!),
    staleTime: CACHE_TTL.STANDARD,
    enabled: !!abcClass,
  })
}

// ─── Traffic Analytics ────────────────────────────────────────────────────────

export function useTrafficAnalytics() {
  const queryParams = useQueryParams()

  return useQuery<TrafficAnalyticsResponse>({
    queryKey: queryKeys.trafficAnalytics(queryParams),
    queryFn: () => api.getTrafficAnalytics(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficOrganic() {
  const queryParams = useQueryParams()

  return useQuery<TrafficOrganicResponse>({
    queryKey: queryKeys.trafficOrganic(queryParams),
    queryFn: () => api.getTrafficOrganic(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficPixelOnly() {
  const queryParams = useQueryParams()

  return useQuery<TrafficPixelOnlyResponse>({
    queryKey: queryKeys.trafficPixelOnly(queryParams),
    queryFn: () => api.getTrafficPixelOnly(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

/**
 * The site's purchase funnel from GA4. A 503 means GA4 is not connected or
 * not answering, which a retry a second later does not change, so it is shown
 * at once rather than asked again.
 */
export function useTrafficFunnel() {
  const queryParams = useQueryParams()
  // Whose visits count is the funnel's own choice, set in the line under the
  // /traffic sections, so it reaches this request and no other.
  const country = useFilterStore(selectFunnelCountry)
  const params = new URLSearchParams(queryParams)
  params.set('country', country)
  const query = params.toString()

  return useQuery<TrafficFunnelResponse>({
    queryKey: queryKeys.trafficFunnel(query),
    queryFn: () => api.getTrafficFunnel(query),
    staleTime: CACHE_TTL.STANDARD,
    retry: (count, error) => !(error instanceof ApiError && error.status === 503) && count < 2,
  })
}

/** KeyCRM's source for orders placed on the website (Shopify). */
const WEBSITE_SOURCE_ID = 4

/**
 * The website's orders in the CRM over exactly these days, every sales type:
 * what the funnel's "bought", which counts people and misses purchases that
 * skip the cart, is set beside. The dates are the funnel's own, so nothing
 * from the header's filters reaches this.
 */
export function useSiteOrders(start: string | undefined, end: string | undefined) {
  const params = new URLSearchParams()
  if (start && end) {
    params.set('start_date', start)
    params.set('end_date', end)
  }
  params.set('source_id', String(WEBSITE_SOURCE_ID))
  params.set('sales_type', 'all')
  const query = params.toString()

  return useQuery<SummaryResponse>({
    queryKey: queryKeys.summary(query),
    queryFn: () => api.getSummary(query),
    enabled: !!start && !!end && start <= end,
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficTrend() {
  const queryParams = useQueryParams()

  return useQuery<TrafficTrendResponse>({
    queryKey: queryKeys.trafficTrend(queryParams),
    queryFn: () => api.getTrafficTrend(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficTransactions(trafficType: string | null, platform: string | null, limit: number, offset: number) {
  const queryParams = useQueryParams()

  const fullParams = new URLSearchParams(queryParams)
  if (trafficType) fullParams.set('traffic_type', trafficType)
  if (platform) fullParams.set('platform', platform)
  fullParams.set('limit', String(limit))
  fullParams.set('offset', String(offset))
  const paramsStr = fullParams.toString()

  return useQuery<TrafficTransactionsResponse>({
    queryKey: [...queryKeys.trafficTransactions(queryParams), trafficType, platform, limit, offset],
    queryFn: () => api.getTrafficTransactions(paramsStr),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficROAS() {
  const queryParams = useQueryParams()

  return useQuery<TrafficROASResponse>({
    queryKey: queryKeys.trafficROAS(queryParams),
    queryFn: () => api.getTrafficROAS(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useTrafficUtmCampaigns(
  trafficType: string | null,
  platform: string | null,
  sortBy: string,
  sortDir: 'asc' | 'desc',
  limit: number,
  offset: number,
) {
  const queryParams = useQueryParams()

  const fullParams = new URLSearchParams(queryParams)
  if (trafficType) fullParams.set('traffic_type', trafficType)
  if (platform) fullParams.set('platform', platform)
  fullParams.set('sort_by', sortBy)
  fullParams.set('sort_dir', sortDir)
  fullParams.set('limit', String(limit))
  fullParams.set('offset', String(offset))
  const paramsStr = fullParams.toString()

  return useQuery<UtmCampaignsResponse>({
    queryKey: [...queryKeys.trafficUtmCampaigns(queryParams), trafficType, platform, sortBy, sortDir, limit, offset],
    queryFn: () => api.getTrafficUtmCampaigns(paramsStr),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useCreateExpense() {
  const queryClient = useQueryClient()
  const queryParams = useQueryParams()

  return useMutation({
    mutationFn: (data: CreateExpenseRequest) => api.createExpense(data),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.trafficROAS(queryParams) })
      queryClient.invalidateQueries({ queryKey: ['manualExpenses'] })
    },
  })
}

export function useDeleteExpense() {
  const queryClient = useQueryClient()
  const queryParams = useQueryParams()

  return useMutation({
    mutationFn: (id: number) => api.deleteExpense(id),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.trafficROAS(queryParams) })
      queryClient.invalidateQueries({ queryKey: ['manualExpenses'] })
    },
  })
}

// ─── Reports ──────────────────────────────────────────────────────────────────

export function useReportSummary() {
  const queryParams = useQueryParams()

  return useQuery<ReportSummaryResponse>({
    queryKey: queryKeys.reportSummary(queryParams),
    queryFn: () => api.getReportSummary(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useReportTopProducts(sourceId: number | null, limit: number) {
  const queryParams = useQueryParams()

  const fullParams = new URLSearchParams(queryParams)
  if (sourceId) fullParams.set('source_id', String(sourceId))
  fullParams.set('limit', String(limit))
  const paramsStr = fullParams.toString()

  return useQuery<ReportTopProductsResponse>({
    queryKey: [...queryKeys.reportTopProducts(queryParams), sourceId, limit],
    queryFn: () => api.getReportTopProducts(paramsStr),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useReportAllProducts(sourceId: number | null) {
  const queryParams = useQueryParams()

  const fullParams = new URLSearchParams(queryParams)
  if (sourceId) fullParams.set('source_id', String(sourceId))
  const paramsStr = fullParams.toString()

  return useQuery<ReportTopProductsResponse>({
    queryKey: [...queryKeys.reportAllProducts(queryParams), sourceId],
    queryFn: () => api.getReportAllProducts(paramsStr),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Marketing Report ────────────────────────────────────────────────────

export function useMarketingReport() {
  const queryParams = useQueryParams()

  return useQuery<MarketingReportResponse>({
    queryKey: queryKeys.marketingReport(queryParams),
    queryFn: () => api.getMarketingReport(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Product Intelligence ───────────────────────────────────────────────────

export function useBasketSummary() {
  const queryParams = useQueryParams()

  return useQuery<BasketSummaryResponse>({
    queryKey: queryKeys.basketSummary(queryParams),
    queryFn: () => api.getBasketSummary(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useProductPairs(productId?: number | null) {
  const queryParams = useQueryParams()

  const fullParams = new URLSearchParams(queryParams)
  if (productId) fullParams.set('product_id', String(productId))
  const paramsStr = fullParams.toString()

  return useQuery<ProductPair[]>({
    queryKey: [...queryKeys.productPairs(queryParams), productId],
    queryFn: () => api.getProductPairs(paramsStr),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useBasketDistribution() {
  const queryParams = useQueryParams()

  return useQuery<BasketBucket[]>({
    queryKey: queryKeys.basketDistribution(queryParams),
    queryFn: () => api.getBasketDistribution(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useCategoryCombos() {
  const queryParams = useQueryParams()

  return useQuery<CategoryCombo[]>({
    queryKey: queryKeys.categoryCombos(queryParams),
    queryFn: () => api.getCategoryCombos(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useBrandAffinity() {
  const queryParams = useQueryParams()

  return useQuery<BrandAffinityPair[]>({
    queryKey: queryKeys.brandAffinity(queryParams),
    queryFn: () => api.getBrandAffinity(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useProductMomentum() {
  const queryParams = useQueryParams()

  return useQuery<ProductMomentumResponse>({
    queryKey: queryKeys.productMomentum(queryParams),
    queryFn: () => api.getProductMomentum(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

// ─── Margin Analysis ───────────────────────────────────────────────────────

export function useMarginOverview() {
  const queryParams = useQueryParams()

  return useQuery<MarginOverviewResponse>({
    queryKey: queryKeys.marginOverview(queryParams),
    queryFn: () => api.getMarginOverview(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useMarginByBrand() {
  const queryParams = useQueryParams()

  return useQuery<MarginByBrandItem[]>({
    queryKey: queryKeys.marginByBrand(queryParams),
    queryFn: () => api.getMarginByBrand(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useMarginByCategory() {
  const queryParams = useQueryParams()

  return useQuery<MarginByCategoryItem[]>({
    queryKey: queryKeys.marginByCategory(queryParams),
    queryFn: () => api.getMarginByCategory(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useMarginTrend() {
  const queryParams = useQueryParams()

  return useQuery<MarginTrendItem[]>({
    queryKey: queryKeys.marginTrend(queryParams),
    queryFn: () => api.getMarginTrend(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useMarginBrandCategory() {
  const queryParams = useQueryParams()

  return useQuery<MarginBrandCategoryItem[]>({
    queryKey: queryKeys.marginBrandCategory(queryParams),
    queryFn: () => api.getMarginBrandCategory(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

export function useMarginAlerts() {
  const queryParams = useQueryParams()

  return useQuery<MarginAlertItem[]>({
    queryKey: queryKeys.marginAlerts(queryParams),
    queryFn: () => api.getMarginAlerts(queryParams),
    staleTime: CACHE_TTL.STANDARD,
  })
}

/**
 * The margin of everything in stock — admins only. The caller passes
 * `enabled: false` for anybody else, so a non-admin never sends the request
 * (the server would refuse it). It takes no header filter: it is the shelf
 * now, not a period. Refetched every ten minutes so a page left open stays
 * close to the hourly stock sync.
 */
export function useStockMargin(enabled: boolean) {
  return useQuery<StockMarginResponse>({
    queryKey: queryKeys.stockMargin(),
    queryFn: () => api.getStockMargin(),
    staleTime: CACHE_TTL.STANDARD,
    refetchInterval: 10 * 60 * 1000,
    enabled,
  })
}

// ─── Financial overview (/financial, admins only) ──────────────────────────
//
// One request for the whole page: thirteen months of revenue, costs, the
// journal's groups, the stock and the bank. The journal and the stock are
// read nightly and the bank hourly, so a few minutes of cache costs nothing.

export function useFinancialOverview(months = 13) {
  return useQuery<FinancialOverviewResponse>({
    queryKey: queryKeys.financialOverview(months),
    queryFn: () => api.getFinancialOverview(months),
    staleTime: CACHE_TTL.STANDARD,
    // A refusal (503, `surface: "financial"`) is answered by the page; the
    // error state retries on its own, so the query does not hammer it too.
    retry: (count, error) => !(error instanceof ApiError && error.status === 503) && count < 2,
  })
}

// ─── SMS Campaigns ──────────────────────────────────────────────────────────

export function useSmsSegments(params: string, enabled = true) {
  const followUp = (p: unknown) => typeof p === 'string' && p.includes('follow_up_of=')
  return useQuery<SmsSegmentsResponse>({
    queryKey: ['smsSegments', params] as const,
    queryFn: () => api.getSmsSegments(params),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
    // Every edit of a condition is a new query. Without this the counts, the
    // sentence's total and "Next" blank out for the length of each request —
    // a flicker under the thumb on every tap. The previous answer stays until
    // the next one lands; never across a switch between a new audience and a
    // follow-up, whose numbers mean different people.
    placeholderData: (previous, previousQuery) =>
      previousQuery && followUp(previousQuery.queryKey[1]) === followUp(params)
        ? previous : undefined,
  })
}

/** One answer of `useSmsAudienceCounts`. */
export type SmsAudienceCount =
  | { status: 'loading' }
  | { status: 'done'; data: SmsSegmentsResponse }
  | { status: 'error' }

/**
 * Previews of several audiences that are not the one being built — how many a
 * template would select, what a group would match without one of its
 * conditions — asked ONE AT A TIME and kept for half an hour.
 *
 * The preview is capped at 60 a minute per client and takes over a second on
 * production; nine template chips asked at once would spend a sixth of the
 * minute in a burst and queue in front of the audience's own count. So each
 * one waits for the one before it to settle, and only `enabled` lets the row
 * ask at all (the caller enables it once the chips are on screen).
 *
 * Its own cache key, not `smsSegments`: a send invalidates the audience's
 * preview, and a template's count from twenty minutes ago is still the count
 * worth showing — refetching nine of them together after every send is the
 * burst this exists to avoid. Never retried: a count that failed shows
 * nothing, and the next visit asks again.
 */
export function useSmsAudienceCounts(
  items: Array<{ key: string; params: string | null }>,
  enabled = true,
): Record<string, SmsAudienceCount> {
  const client = useQueryClient()
  const keyOf = (params: string) => ['smsAudienceCount', params] as const
  const settled = (params: string) => {
    const state = client.getQueryState(keyOf(params))
    return state?.status === 'success' || state?.status === 'error'
  }

  // One query per distinct question, in the order first asked. `useQueries`
  // does not take one key twice — observers get shared and updates lost, and
  // the queue below stalls — and two items asking the same thing (a template
  // and a group's preview can) need one answer anyway.
  const asked: string[] = []
  for (const { params } of items) {
    if (params != null && !asked.includes(params)) asked.push(params)
  }

  // Only the first unsettled one may ask; the ones after it wait their turn.
  const turns: boolean[] = []
  for (let i = 0, open = true; i < asked.length; i++) {
    turns.push(enabled && open)
    if (!settled(asked[i])) open = false
  }
  const results = useQueries({
    queries: asked.map((params, i) => ({
      queryKey: keyOf(params),
      queryFn: () => api.getSmsSegments(params),
      enabled: turns[i],
      staleTime: CACHE_TTL.COMPUTED,
      gcTime: CACHE_TTL.COMPUTED,
      refetchOnMount: false,
      refetchOnReconnect: false,
      retry: false,
    })),
  })

  const out: Record<string, SmsAudienceCount> = {}
  for (const { key, params } of items) {
    if (params == null) continue
    const r = results[asked.indexOf(params)]
    out[key] = r.data ? { status: 'done', data: r.data }
      : r.isError ? { status: 'error' }
      : { status: 'loading' }
  }
  return out
}

// The bot is asked at most every two minutes by the server (its cache is for
// the bot); asking more often here would only read that cache back.
export function useTgBotActivity(days: number) {
  return useQuery<TgBotActivityResponse>({
    queryKey: ['tgBotActivity', days] as const,
    queryFn: () => api.getTgBotActivity(days),
    staleTime: CACHE_TTL.REALTIME,
  })
}

export function useSmsCampaigns(enabled = true) {
  return useQuery<SmsCampaignsResponse>({
    queryKey: ['smsCampaigns'] as const,
    queryFn: () => api.getSmsCampaigns(),
    staleTime: CACHE_TTL.REALTIME,
    enabled,
  })
}

export function useSmsCampaignResults(
  campaign: string | null, windowDays: number, deliveredOnly = false,
) {
  return useQuery<SmsCampaignResultsResponse>({
    queryKey: ['smsCampaignResults', campaign, windowDays, deliveredOnly] as const,
    queryFn: () =>
      api.getSmsCampaignResults(campaign as string, windowDays, deliveredOnly),
    staleTime: CACHE_TTL.REALTIME,
    enabled: Boolean(campaign),
    // A frozen-but-unsent campaign answers 409; retrying cannot change that.
    retry: false,
  })
}

export function useMarkSmsCampaignSent() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: ({ campaign, sentAt }: { campaign: string; sentAt?: string }) =>
      api.markSmsCampaignSent(campaign, sentAt),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['smsCampaigns'] })
      queryClient.invalidateQueries({ queryKey: ['smsCampaignResults'] })
    },
  })
}

export function useSendSmsCampaign() {
  const queryClient = useQueryClient()

  return useMutation<
    SmsSendResult, Error,
    {
      campaign: string
      text: string
      /** The campaign name as typed back; the server refuses a send without it. */
      confirmCampaign: string
      channel: SmsChannel
      viber?: SmsViberOptions
    }
  >({
    mutationFn: ({ campaign, text, confirmCampaign, channel, viber }) =>
      api.sendSmsCampaign(campaign, text, confirmCampaign, channel, viber),
    onSuccess: () => {
      // The send stamps sent_at and creates opt-outs, so both the campaign list
      // and the next segmentation are stale.
      queryClient.invalidateQueries({ queryKey: ['smsCampaigns'] })
      queryClient.invalidateQueries({ queryKey: ['smsSegments'] })
    },
    // Spent or not — a refusal may be the balance itself — the figure on
    // screen is no longer the one to trust. The roster's counts moved too.
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: ['smsBalance'] })
      queryClient.invalidateQueries({ queryKey: ['smsSendProgress'] })
    },
  })
}

export function useSmsAudiencePresets(enabled = true) {
  return useQuery<SmsAudiencePresetsResponse>({
    queryKey: ['smsAudiencePresets'] as const,
    queryFn: () => api.getSmsAudiencePresets(),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

export function useSaveSmsAudiencePreset() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: ({ name, criteria }: { name: string; criteria: unknown }) =>
      api.saveSmsAudiencePreset(name, criteria),
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: ['smsAudiencePresets'] }),
  })
}

export function useDeleteSmsAudiencePreset() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (name: string) => api.deleteSmsAudiencePreset(name),
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: ['smsAudiencePresets'] }),
  })
}

/** Freeze the audience as a campaign. The roster is recorded at this instant. */
export function useCreateSmsCampaign() {
  const queryClient = useQueryClient()

  return useMutation<SmsCreateCampaignResponse, Error, string>({
    mutationFn: (params: string) => api.createSmsCampaign(params),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['smsCampaigns'] }),
  })
}

/** A rehearsal send. Nothing is invalidated because nothing is written. */
export function useSendTestSms() {
  return useMutation<
    SmsTestSendResult, Error,
    { phone: string; text: string; channel: SmsChannel; viber?: SmsViberOptions }
  >({
    mutationFn: ({ phone, text, channel, viber }) =>
      api.sendTestSms(phone, text, channel, viber),
  })
}

/** Which channels this deployment can send on. Configuration, so rarely stale. */
export function useSmsChannels() {
  return useQuery<SmsChannelsResponse>({
    queryKey: ['smsChannels'] as const,
    queryFn: () => api.getSmsChannels(),
    staleTime: CACHE_TTL.STATIC,
  })
}

/** The channels with the gateway's balance, read afresh each time the send
 *  dialog opens: the figure has to be today's, not the one cached when the
 *  page loaded. The server checks it again before sending. */
export function useSmsBalance() {
  return useQuery<SmsChannelsResponse>({
    queryKey: ['smsBalance'] as const,
    queryFn: () => api.getSmsChannels(true),
    staleTime: 0,
    refetchOnMount: 'always',
    retry: false,
  })
}

/** How far a send has got, polled while it runs. The send is one request that
 *  answers only at the end, about 4.5 s per 1 000 recipients, and it records
 *  each batch on the roster as it lands. Polling the roster is how the dialog
 *  shows it moving instead of "Sending…" for a minute. */
export function useSmsSendProgress(
  campaign: string,
  { enabled = true, poll = false }: { enabled?: boolean; poll?: boolean } = {},
) {
  return useQuery<SmsSendProgress>({
    queryKey: ['smsSendProgress', campaign] as const,
    queryFn: () => api.getSmsSendProgress(campaign),
    enabled,
    refetchInterval: poll ? 1500 : false,
    staleTime: poll ? 0 : 30_000,
    retry: false,
  })
}

/** Send the rest of a send that broke off (`send-rest`). */
export function useSendRestOfSmsCampaign() {
  const queryClient = useQueryClient()
  return useMutation<SmsSendResult, Error, { campaign: string; confirmCampaign: string }>({
    mutationFn: ({ campaign, confirmCampaign }) =>
      api.sendRestOfSmsCampaign(campaign, confirmCampaign),
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: ['smsCampaigns'] })
      queryClient.invalidateQueries({ queryKey: ['smsSendProgress'] })
      queryClient.invalidateQueries({ queryKey: ['smsBalance'] })
    },
  })
}

// ─── Promotions calendar ─────────────────────────────────────────────────────
//
// One list query, cancelled ones included: the page filters them behind its
// "show cancelled" toggle, so the toggle is instant and can say how many
// there are. The server's default window is today − 90 .. today + 365, which
// holds both of the page's lists.

export function usePromotions(enabled = true) {
  return useQuery<PromotionsResponse>({
    queryKey: queryKeys.promotions(),
    queryFn: () => api.getPromotions({ includeCancelled: true }),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

/** A promotion's saved states, newest first: asked when its history opens. */
export function usePromotionVersions(id: number, enabled: boolean) {
  return useQuery<PromotionVersionsResponse>({
    queryKey: queryKeys.promotionVersions(id),
    queryFn: () => api.getPromotionVersions(id),
    staleTime: CACHE_TTL.STANDARD,
    enabled,
  })
}

/**
 * After any write: the list, every history under it (its keys start with the
 * list's) and the forecast of every sales type, whose month badge says a line
 * per planned promotion. A refusal invalidates too — a 409 means the
 * promotion moved under the page (somebody cancelled it meanwhile), and the
 * list on screen is the one to correct.
 */
function useInvalidatePromotions() {
  const queryClient = useQueryClient()
  return () => {
    void queryClient.invalidateQueries({ queryKey: queryKeys.promotions() })
    void queryClient.invalidateQueries({ queryKey: queryKeys.revenueForecastAll() })
  }
}

/**
 * What a page does after each write, whichever write it was: its toast, its
 * form closed, its row no longer busy. They are given to `useMutation`, never
 * to `mutate`: TanStack calls `mutate`'s callbacks for the newest call of the
 * hook only, so a second cancel sent before the first one answered took the
 * first one's error toast and its form close with it (review of #397).
 */
export interface PromotionWriteEffects<TVariables> {
  onSuccess?: (saved: Promotion, variables: TVariables) => void
  onError?: (error: Error, variables: TVariables) => void
  /** After either, once the lists have been asked for again. */
  onSettled?: (variables: TVariables) => void
}

export interface SavePromotionVariables {
  /** None for a new promotion. */
  id?: number
  body: PromotionIn
}

function usePromotionWrite<TVariables>(
  write: (variables: TVariables) => Promise<Promotion>,
  effects: PromotionWriteEffects<TVariables>,
) {
  const invalidate = useInvalidatePromotions()
  return useMutation<Promotion, Error, TVariables>({
    mutationFn: write,
    onSuccess: (saved, variables) => effects.onSuccess?.(saved, variables),
    onError: (error, variables) => effects.onError?.(error, variables),
    onSettled: (_saved, _error, variables) => {
      invalidate()
      effects.onSettled?.(variables)
    },
  })
}

/** Create (no `id`) or save a new version of (`id`) a promotion. */
export function useSavePromotion(effects: PromotionWriteEffects<SavePromotionVariables> = {}) {
  return usePromotionWrite<SavePromotionVariables>(
    ({ id, body }) => (id === undefined ? api.createPromotion(body) : api.updatePromotion(id, body)),
    effects,
  )
}

export function useCancelPromotion(effects: PromotionWriteEffects<number> = {}) {
  return usePromotionWrite<number>((id) => api.cancelPromotion(id), effects)
}

/** «Верно»: confirm a promotion made from an SMS send. */
export function useConfirmPromotion(effects: PromotionWriteEffects<number> = {}) {
  return usePromotionWrite<number>((id) => api.confirmPromotion(id), effects)
}

export function useRestorePromotion(effects: PromotionWriteEffects<number> = {}) {
  return usePromotionWrite<number>((id) => api.restorePromotion(id), effects)
}
