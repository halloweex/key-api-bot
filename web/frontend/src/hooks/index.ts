export {
  // Query keys
  queryKeys,
  // Summary & Revenue
  useSummary,
  useReturns,
  useRevenueTrend,
  useRevenueCustomerSplit,
  useMaxForecastDate,
  useMonthForecastOutlook,
  // Sales
  useSalesBySource,
  // Products
  useTopProducts,
  useProductPerformance,
  // Categories
  useCategories,
  useChildCategories,
  useCategoryBreakdown,
  // Customers
  useCustomerInsights,
  useCohortRetention,
  usePurchaseTiming,
  useCohortLTV,
  useAtRiskCustomers,
  // Brands
  useBrands,
  usePromocodes,
  useBrandAnalytics,
  usePromocodeAnalytics,
  // Expenses
  useExpenseTypes,
  useExpenseSummary,
  useProfitAnalysis,
  // Goals
  useGoals,
  useGoalHistory,
  useSetGoal,
  useResetGoal,
  // Smart Goals
  useSmartGoals,
  useSeasonality,
  useGrowthMetrics,
  useWeeklyPatterns,
  useGoalForecast,
  useRecalculateSeasonality,
  // Stock
  useStockSummary,
  useInventoryTrend,
  // V2 Inventory Analysis
  useInventoryAnalysis,
  useStockActions,
  useBrandRotation,
  useSkuRotation,
  useRestockAlerts,
  useRestock,
  useWarehouseStocks,
  useAssortmentMatrix,
  useStopPurchase,
  useRestorePurchase,
  useInventoryTurnover,
  useAbcSkus,
  // Traffic Analytics
  useTrafficAnalytics,
  useTrafficOrganic,
  useTrafficPixelOnly,
  useTrafficFunnel,
  useTrafficTrend,
  useTrafficTransactions,
  useTrafficROAS,
  useTrafficUtmCampaigns,
  useCreateExpense,
  useDeleteExpense,
  // Margin Analysis
  useMarginOverview,
  useMarginByBrand,
  useMarginByCategory,
  useMarginTrend,
  useMarginBrandCategory,
  useMarginAlerts,
  useStockMargin,
  // Financial overview
  useFinancialOverview,
  // Promotions calendar
  usePromotions,
  usePromotionVersions,
  useSavePromotion,
  useCancelPromotion,
  useRestorePromotion,
  useConfirmPromotion,
} from './useApi'

// Shared chart hooks
export { useSourceChartData } from './useSourceChartData'
export type { SourceChartDataPoint, SourceChartData } from './useSourceChartData'

// WebSocket
export { useWebSocket } from './useWebSocket'
export type { ConnectionState, WebSocketEvent, WebSocketMessage } from './useWebSocket'

// Auth
export {
  useAuth,
  usePermission,
  useRole,
  useIsAdmin,
  useUserDisplayName,
  authQueryKey,
} from './useAuth'

// Router
export { useRouter, navigate } from './useRouter'

// Animated number
export { useAnimatedNumber } from './useAnimatedNumber'
