/**
 * API Client with timeout, abort support, and enhanced error handling.
 */

import type {
  SummaryResponse,
  ReturnsResponse,
  RevenueTrendResponse,
  RevenueCustomerSplitResponse,
  RevenueForecast,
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
  CategoryBreakdown,
  Category,
  Brand,
  Promocode,
  ExpenseType,
  HealthResponse,
  GoalsResponse,
  GoalHistoryResponse,
  SetGoalResponse,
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
  AssortmentMatrixResponse,
  PurchaseStop,
  PurchaseStopIn,
  CurrentUserResponse,
  AdminUsersResponse,
  AdminUser,
  UserRole,
  UserStatus,
  PermissionsMatrixResponse,
  UpdatePermissionResponse,
  UpdateUserFeaturesResponse,
  AccessRequestsResponse,
  TabFeature,
  TrafficAnalyticsResponse,
  TrafficOrganicResponse,
  TrafficPixelOnlyResponse,
  TrafficFunnelResponse,
  TrafficTrendResponse,
  TrafficTransactionsResponse,
  TrafficROASResponse,
  UtmCampaignsResponse,
  CreateExpenseRequest,
  CreateExpenseResponse,
  DeleteExpenseResponse,
  ReportSummaryResponse,
  ReportTopProductsResponse,
  BasketSummaryResponse,
  ProductPair,
  BasketBucket,
  CategoryCombo,
  BrandAffinityPair,
  ProductMomentumResponse,
  ABCSkuItem,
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
  SmsAudiencePreset,
  SmsAudiencePresetsResponse,
  SmsCreateCampaignResponse,
  Promotion,
  PromotionIn,
  PromotionsResponse,
  PromotionVersionsResponse,
} from '../types/api'

// Column-level permission update: only the flags present are sent and written.
export type PermissionChanges = Partial<{ view: boolean; edit: boolean; delete: boolean }>

// ─── Configuration ───────────────────────────────────────────────────────────

const API_BASE = '/api'
const DEFAULT_TIMEOUT = 10000 // 10 seconds (reduced from 30s - faster failure detection)

// ─── Request Deduplication ──────────────────────────────────────────────────
// Prevents duplicate requests when users rapidly click filters.
//
// A GET joins the same GET in flight only when no write was sent or answered
// since that one left. A refetch asked for after a save must see the save,
// and the request it would join may have been read before the save
// committed: its answer would stand on the page until the next refetch.
// After two quick saves on /marketing the list stayed as it was before the
// second one (2026-11-20).

/** Moves on every write's request and again on its answer. */
let writeEpoch = 0

interface PendingRequest {
  promise: Promise<unknown>
  /** `writeEpoch` when it left. */
  epoch: number
}

const pendingRequests = new Map<string, PendingRequest>()

function dedupKey(endpoint: string, queryParams?: string): string {
  return queryParams ? `${endpoint}?${queryParams}` : endpoint
}

// ─── Error Classes ───────────────────────────────────────────────────────────

export class ApiError extends Error {
  status: number
  code: string
  /**
   * The JSON the server answered with, when it was an object. A refusal names
   * itself there — `reason` beside `detail`, with its figures — so a page can
   * say it in its reader's language instead of showing the English `detail`
   * (`utils/smsRefusal.ts`).
   */
  body?: Record<string, unknown>

  constructor(status: number, message: string, code = 'API_ERROR', body?: Record<string, unknown>) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
    this.body = body
  }

  /**
   * Build an error that prefers what the server actually said.
   *
   * The canned per-status text below is a fallback for responses with no
   * usable body. On its own it actively misleads: a TurboSMS refusal comes
   * back as 502 with the gateway's reason in `detail`, and reporting that as
   * "Server is restarting" sends the reader to check the wrong thing.
   */
  static async from(response: Response): Promise<ApiError> {
    const fallback = ApiError.fromResponse(response)
    try {
      const body = await response.json()
      const detail = typeof body?.detail === 'string' ? body.detail : null
      const object = body && typeof body === 'object' && !Array.isArray(body)
        ? body as Record<string, unknown> : undefined
      return detail
        ? new ApiError(response.status, detail, fallback.code, object)
        : fallback
    } catch {
      return fallback
    }
  }

  static fromResponse(response: Response): ApiError {
    const status = response.status

    // Map common HTTP statuses to meaningful messages
    const messages: Record<number, string> = {
      400: 'Invalid request parameters',
      401: 'Authentication required',
      403: 'Access denied',
      404: 'Resource not found',
      429: 'Too many requests, please slow down',
      500: 'Server error, please try again',
      502: 'Server is restarting, please wait...',
      503: 'Service temporarily unavailable',
      504: 'Server is taking too long to respond',
    }

    const message = messages[status] || `API error: ${response.statusText}`
    const code = status >= 500 ? 'SERVER_ERROR' : 'CLIENT_ERROR'

    return new ApiError(status, message, code)
  }
}

export class NetworkError extends Error {
  code: string

  constructor(message: string, code = 'NETWORK_ERROR') {
    super(message)
    this.name = 'NetworkError'
    this.code = code
  }
}

export class TimeoutError extends Error {
  constructor(timeout: number) {
    super(`Request timed out after ${timeout}ms`)
    this.name = 'TimeoutError'
  }
}

// ─── Fetch with Timeout ──────────────────────────────────────────────────────

interface FetchOptions {
  timeout?: number
  signal?: AbortSignal
}

async function fetchWithTimeout(
  url: string,
  options: FetchOptions = {}
): Promise<Response> {
  const { timeout = DEFAULT_TIMEOUT, signal: externalSignal } = options

  // Create abort controller for timeout
  const controller = new AbortController()
  const timeoutId = setTimeout(() => controller.abort(), timeout)

  // Combine external signal with timeout signal
  const signal = externalSignal
    ? combineSignals(externalSignal, controller.signal)
    : controller.signal

  try {
    // Never from the browser's HTTP cache. TanStack Query decides what to
    // reuse, and a refetch it asks for after a save must reach the server
    // (nginx says `no-cache` for /api/ as well).
    const response = await fetch(url, { signal, cache: 'no-store' })
    clearTimeout(timeoutId)
    return response
  } catch (error) {
    clearTimeout(timeoutId)

    if (error instanceof Error) {
      if (error.name === 'AbortError') {
        // Check if it was our timeout or external abort
        if (controller.signal.aborted && !externalSignal?.aborted) {
          throw new TimeoutError(timeout)
        }
        throw error // Re-throw external abort
      }

      // Network errors (offline, DNS failure, etc.)
      throw new NetworkError(
        navigator.onLine
          ? 'Unable to connect to server'
          : 'No internet connection',
        navigator.onLine ? 'CONNECTION_FAILED' : 'OFFLINE'
      )
    }

    throw error
  }
}

/**
 * Combines multiple AbortSignals into one.
 * Uses native AbortSignal.any() for proper cleanup (no memory leaks).
 */
function combineSignals(...signals: AbortSignal[]): AbortSignal {
  // Use native AbortSignal.any() if available (modern browsers)
  // This properly handles cleanup when signals are no longer needed
  if ('any' in AbortSignal) {
    return AbortSignal.any(signals)
  }

  // Fallback for older browsers (Safari < 17.4, Firefox < 124)
  const controller = new AbortController()

  for (const signal of signals) {
    if (signal.aborted) {
      controller.abort(signal.reason)
      break
    }
    signal.addEventListener('abort', () => controller.abort(signal.reason), { once: true })
  }

  return controller.signal
}

// ─── Core Fetch Function ─────────────────────────────────────────────────────

async function fetchApi<T>(
  endpoint: string,
  queryParams?: string,
  options?: FetchOptions
): Promise<T> {
  const url = queryParams
    ? `${API_BASE}${endpoint}?${queryParams}`
    : `${API_BASE}${endpoint}`

  // Request deduplication - prevent duplicate in-flight requests, unless a
  // write came between them (see `writeEpoch`).
  const key = dedupKey(endpoint, queryParams)
  const pending = pendingRequests.get(key)
  if (pending && pending.epoch === writeEpoch) {
    return pending.promise as Promise<T>
  }

  const request = (async () => {
    const response = await fetchWithTimeout(url, options)

    if (!response.ok) {
      throw await ApiError.from(response)
    }

    try {
      return await response.json()
    } catch {
      throw new ApiError(response.status, 'Invalid response format', 'PARSE_ERROR')
    }
  })()

  // An older request still in flight under this key keeps running for
  // whoever awaits it; later callers join this one.
  const entry: PendingRequest = { promise: request, epoch: writeEpoch }
  pendingRequests.set(key, entry)

  try {
    return await request
  } finally {
    if (pendingRequests.get(key) === entry) pendingRequests.delete(key)
  }
}

async function fetchApiMutation<T>(
  endpoint: string,
  method: 'POST' | 'PUT' | 'DELETE' | 'PATCH',
  options?: FetchOptions
): Promise<T> {
  const { timeout = DEFAULT_TIMEOUT, signal: externalSignal } = options || {}

  const controller = new AbortController()
  const timeoutId = setTimeout(() => controller.abort(), timeout)

  const signal = externalSignal
    ? combineSignals(externalSignal, controller.signal)
    : controller.signal

  // A write: no GET that left before it is reused after it (`writeEpoch`).
  writeEpoch += 1
  try {
    const response = await fetch(`${API_BASE}${endpoint}`, { method, signal })
    clearTimeout(timeoutId)

    if (!response.ok) {
      throw await ApiError.from(response)
    }

    return await response.json()
  } catch (error) {
    clearTimeout(timeoutId)

    if (error instanceof ApiError) {
      throw error
    }

    if (error instanceof Error) {
      if (error.name === 'AbortError') {
        if (controller.signal.aborted && !externalSignal?.aborted) {
          throw new TimeoutError(timeout)
        }
        throw error
      }

      throw new NetworkError(
        navigator.onLine ? 'Unable to connect to server' : 'No internet connection',
        navigator.onLine ? 'CONNECTION_FAILED' : 'OFFLINE'
      )
    }

    throw error
  } finally {
    writeEpoch += 1
  }
}

async function fetchApiMutationWithBody<T>(
  endpoint: string,
  method: 'POST' | 'PUT' | 'DELETE' | 'PATCH',
  body: unknown,
  options?: FetchOptions
): Promise<T> {
  const { timeout = DEFAULT_TIMEOUT, signal: externalSignal } = options || {}

  const controller = new AbortController()
  const timeoutId = setTimeout(() => controller.abort(), timeout)

  const signal = externalSignal
    ? combineSignals(externalSignal, controller.signal)
    : controller.signal

  // A write: no GET that left before it is reused after it (`writeEpoch`).
  writeEpoch += 1
  try {
    const response = await fetch(`${API_BASE}${endpoint}`, {
      method,
      signal,
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    })
    clearTimeout(timeoutId)

    if (!response.ok) {
      throw await ApiError.from(response)
    }

    return await response.json()
  } catch (error) {
    clearTimeout(timeoutId)

    if (error instanceof ApiError) {
      throw error
    }

    if (error instanceof Error) {
      if (error.name === 'AbortError') {
        if (controller.signal.aborted && !externalSignal?.aborted) {
          throw new TimeoutError(timeout)
        }
        throw error
      }

      throw new NetworkError(
        navigator.onLine ? 'Unable to connect to server' : 'No internet connection',
        navigator.onLine ? 'CONNECTION_FAILED' : 'OFFLINE'
      )
    }

    throw error
  } finally {
    writeEpoch += 1
  }
}

// ─── API Client ──────────────────────────────────────────────────────────────

export const api = {
  // Summary
  getSummary: (params: string, options?: FetchOptions) =>
    fetchApi<SummaryResponse>('/summary', params, options),

  // Returns
  getReturns: (params: string, options?: FetchOptions) =>
    fetchApi<ReturnsResponse>('/returns', params, options),

  // Revenue
  getRevenueTrend: (params: string, options?: FetchOptions) =>
    fetchApi<RevenueTrendResponse>('/revenue/trend', params, options),

  getRevenueCustomerSplit: (params: string, options?: FetchOptions) =>
    fetchApi<RevenueCustomerSplitResponse>('/revenue/customer-split', params, options),

  getRevenueForecast: (salesType: string, options?: FetchOptions) =>
    fetchApi<RevenueForecast>('/revenue/forecast', `sales_type=${salesType}`, options),

  // Sales
  getSalesBySource: (params: string, options?: FetchOptions) =>
    fetchApi<SalesBySourceResponse>('/sales/by-source', params, options),

  // Products
  getTopProducts: (params: string, options?: FetchOptions) =>
    fetchApi<TopProductsResponse>('/products/top', params, options),

  getProductPerformance: (params: string, options?: FetchOptions) =>
    fetchApi<ProductPerformanceResponse>('/products/performance', params, options),

  // Categories
  getCategories: (options?: FetchOptions) =>
    fetchApi<Category[]>('/categories', undefined, options),

  getChildCategories: (parentId: number, options?: FetchOptions) =>
    fetchApi<Category[]>(`/categories/${parentId}/children`, undefined, options),

  getCategoryBreakdown: (parentCategory: string, params: string, options?: FetchOptions) =>
    fetchApi<CategoryBreakdown>(
      '/categories/breakdown',
      `${params}&parent_category=${encodeURIComponent(parentCategory)}`,
      options
    ),

  // Customers
  getCustomerInsights: (params: string, options?: FetchOptions) =>
    fetchApi<CustomerInsightsResponse>('/customers/insights', params, options),

  getCohortRetention: (
    monthsBack = 12,
    retentionMonths = 6,
    salesType = 'retail',
    includeRevenue = true,
    options?: FetchOptions
  ) =>
    fetchApi<EnhancedCohortRetentionResponse>(
      '/customers/cohort-retention',
      `months_back=${monthsBack}&retention_months=${retentionMonths}&sales_type=${salesType}&include_revenue=${includeRevenue}`,
      options
    ),

  getPurchaseTiming: (
    monthsBack = 12,
    salesType = 'retail',
    options?: FetchOptions
  ) =>
    fetchApi<PurchaseTimingResponse>(
      '/customers/purchase-timing',
      `months_back=${monthsBack}&sales_type=${salesType}`,
      options
    ),

  getCohortLTV: (
    monthsBack = 12,
    retentionMonths = 12,
    salesType = 'retail',
    options?: FetchOptions
  ) =>
    fetchApi<CohortLTVResponse>(
      '/customers/cohort-ltv',
      `months_back=${monthsBack}&retention_months=${retentionMonths}&sales_type=${salesType}`,
      options
    ),

  getAtRiskCustomers: (
    daysThreshold = 90,
    monthsBack = 12,
    salesType = 'retail',
    options?: FetchOptions
  ) =>
    fetchApi<AtRiskResponse>(
      '/customers/at-risk',
      `days_threshold=${daysThreshold}&months_back=${monthsBack}&sales_type=${salesType}`,
      options
    ),

  // Brands
  getBrands: (options?: FetchOptions) =>
    fetchApi<Brand[]>('/brands', undefined, options),

  getPromocodes: (options?: FetchOptions) =>
    fetchApi<Promocode[]>('/promocodes', undefined, options),

  getBrandAnalytics: (params: string, options?: FetchOptions) =>
    fetchApi<BrandAnalyticsResponse>('/brands/analytics', params, options),

  getPromocodeAnalytics: (params: string, options?: FetchOptions) =>
    fetchApi<PromocodeAnalyticsResponse>('/promocodes/analytics', params, options),

  // Expenses
  getExpenseTypes: (options?: FetchOptions) =>
    fetchApi<ExpenseType[]>('/expense-types', undefined, options),

  getExpenseSummary: (params: string, options?: FetchOptions) =>
    fetchApi<ExpenseSummaryResponse>('/expenses/summary', params, options),

  getProfitAnalysis: (params: string, options?: FetchOptions) =>
    fetchApi<ProfitAnalysisResponse>('/expenses/profit', params, options),

  // Health
  getHealth: (options?: FetchOptions) =>
    fetchApi<HealthResponse>('/health', undefined, options),

  // Goals
  getGoals: (salesType = 'retail', options?: FetchOptions) =>
    fetchApi<GoalsResponse>('/goals', `sales_type=${salesType}`, options),

  getGoalHistory: (
    periodType: string,
    weeksBack = 4,
    salesType = 'retail',
    options?: FetchOptions
  ) =>
    fetchApi<GoalHistoryResponse>(
      '/goals/history',
      `period_type=${periodType}&weeks_back=${weeksBack}&sales_type=${salesType}`,
      options
    ),

  setGoal: (
    periodType: string,
    amount: number,
    growthFactor = 1.10,
    options?: FetchOptions
  ): Promise<SetGoalResponse> =>
    fetchApiMutation<SetGoalResponse>(
      `/goals?period_type=${periodType}&amount=${amount}&growth_factor=${growthFactor}`,
      'POST',
      options
    ),

  resetGoal: (
    periodType: string,
    salesType = 'retail',
    options?: FetchOptions
  ): Promise<SetGoalResponse> =>
    fetchApiMutation<SetGoalResponse>(
      `/goals/${periodType}?sales_type=${salesType}`,
      'DELETE',
      options
    ),

  // Smart Goals
  getSmartGoals: (salesType = 'retail', year?: number, month?: number, options?: FetchOptions) => {
    let params = `sales_type=${salesType}`
    if (year != null) params += `&year=${year}`
    if (month != null) params += `&month=${month}`
    return fetchApi<SmartGoalsResponse>('/goals/smart', params, options)
  },

  getSeasonality: (salesType = 'retail', options?: FetchOptions) =>
    fetchApi<Record<number, SeasonalityIndex>>('/goals/seasonality', `sales_type=${salesType}`, options),

  getGrowthMetrics: (salesType = 'retail', options?: FetchOptions) =>
    fetchApi<GrowthMetrics>('/goals/growth', `sales_type=${salesType}`, options),

  getWeeklyPatterns: (salesType = 'retail', options?: FetchOptions) =>
    fetchApi<Record<number, Record<number, number>>>('/goals/weekly-patterns', `sales_type=${salesType}`, options),

  getGoalForecast: (
    year: number,
    month: number,
    salesType = 'retail',
    recalculate = false,
    options?: FetchOptions
  ) =>
    fetchApi<GoalForecastResponse>(
      '/goals/forecast',
      `year=${year}&month=${month}&sales_type=${salesType}&recalculate=${recalculate}`,
      options
    ),

  recalculateSeasonality: (
    salesType = 'retail',
    options?: FetchOptions
  ): Promise<{ status: string; message: string; summary: { monthsCalculated: number; overallYoY: number; yearsAnalyzed: number } }> =>
    fetchApiMutation(
      `/goals/recalculate?sales_type=${salesType}`,
      'POST',
      options
    ),

  // Stocks
  getStockSummary: (limit = 20, options?: FetchOptions) =>
    fetchApi<StockSummaryResponse>('/stocks/summary', `limit=${limit}`, options),

  getInventoryTrend: (days = 90, granularity: 'daily' | 'monthly' = 'daily', options?: FetchOptions) =>
    fetchApi<InventoryTrendResponse>('/stocks/trend', `days=${days}&granularity=${granularity}`, options),

  getInventoryTurnover: (params: {
    days?: number; leadTime?: number; safetyMultiplier?: number;
    bufferDays?: number; maxAcceptableDays?: number;
  } = {}, options?: FetchOptions) => {
    const p = new URLSearchParams()
    p.set('days', String(params.days ?? 30))
    if (params.leadTime != null) p.set('lead_time', String(params.leadTime))
    if (params.safetyMultiplier != null) p.set('safety_multiplier', String(params.safetyMultiplier))
    if (params.bufferDays != null) p.set('buffer_days', String(params.bufferDays))
    if (params.maxAcceptableDays != null) p.set('max_acceptable_days', String(params.maxAcceptableDays))
    return fetchApi<InventoryTurnoverResponse>('/stocks/turnover', p.toString(), options)
  },

  getAbcSkus: (abcClass: string, options?: FetchOptions) =>
    fetchApi<ABCSkuItem[]>(`/stocks/abc/${abcClass}`, undefined, options),

  // V2 Inventory Analysis (view-based)
  getInventoryAnalysis: (options?: FetchOptions) =>
    fetchApi<InventoryAnalysisResponse>('/stocks/analysis', undefined, options),

  getBrandRotation: (options?: FetchOptions) =>
    fetchApi<BrandRotationItem[]>('/stocks/brand-rotation', undefined, options),

  getSkus: (options?: FetchOptions) =>
    fetchApi<SkuRotationItem[]>('/stocks/skus', undefined, options),

  getStockActions: (options?: FetchOptions) =>
    fetchApi<StockAction[]>('/stocks/actions', undefined, options),

  getRestockAlerts: (options?: FetchOptions) =>
    fetchApi<RestockAlert[]>('/stocks/alerts', undefined, options),

  // «Дозаказ»: what to order, judged on the days each product was in stock
  // (web/routes/api/inventory.py, core/restock.py). Profit for admins only.
  getRestock: (options?: FetchOptions) =>
    fetchApi<RestockResponse>('/stocks/restock', undefined, options),

  // The warehouse and the offline store apart (core/warehouse_stocks.py).
  getWarehouseStocks: (options?: FetchOptions) =>
    fetchApi<WarehouseStocksResponse>('/stocks/warehouses', undefined, options),

  // The assortment matrix — the profit core and the products that bring new
  // customers, by the rule the owner approved (web/routes/api/assortment.py).
  // «Дозаказ» draws it when it is there; a 404 is "not served yet".
  getAssortmentMatrix: (options?: FetchOptions) =>
    fetchApi<AssortmentMatrixResponse>('/assortment/matrix', undefined, options),

  // «Больше не закупаем» on a «Дозаказ» row: one product or its whole brand
  // (web/routes/api/assortment.py, `inventory` edit). A mark already there is
  // answered as it is, `created: false`; «Вернуть» takes it back, keeping the
  // history, and a mark no longer standing is a 404.
  stopPurchase: (body: PurchaseStopIn) =>
    fetchApiMutationWithBody<{ stop: PurchaseStop; created: boolean }>('/assortment/stops', 'POST', body),

  restorePurchase: (id: number) =>
    fetchApiMutation<{ restored: boolean; id: number }>(`/assortment/stops/${id}`, 'DELETE'),

  // Inside Telegram a page cannot save a file, so the bot sends it to the
  // user's own chat instead (utils/deliverFile.ts).
  sendFileToMyChat: (filename: string, content: string) =>
    fetchApiMutationWithBody<{ sent: boolean }>(
      '/me/send-file', 'POST', { filename, content }, { timeout: 30000 }),

  // Auth
  getCurrentUser: (options?: FetchOptions) =>
    fetchApi<CurrentUserResponse>('/me', undefined, options),

  updatePreferences: (body: { language: string }, options?: FetchOptions) =>
    fetchApiMutationWithBody<{ language: string }>('/me/preferences', 'PATCH', body, options),

  // Admin User Management
  getAdminUsers: (
    status?: UserStatus,
    role?: UserRole,
    limit = 100,
    offset = 0,
    options?: FetchOptions
  ) => {
    const params = new URLSearchParams()
    if (status) params.append('status', status)
    if (role) params.append('role', role)
    params.append('limit', String(limit))
    params.append('offset', String(offset))
    return fetchApi<AdminUsersResponse>('/admin/users', params.toString(), options)
  },

  getAdminUser: (userId: number, options?: FetchOptions) =>
    fetchApi<{ user: AdminUser }>(`/admin/users/${userId}`, undefined, options),

  updateUserRole: (userId: number, role: UserRole, options?: FetchOptions) =>
    fetchApiMutation<{ success: boolean; user_id: number; role: UserRole }>(
      `/admin/users/${userId}/role?role=${role}`,
      'PATCH',
      options
    ),

  updateUserStatus: (userId: number, status: UserStatus, options?: FetchOptions) =>
    fetchApiMutation<{ success: boolean; user_id: number; status: UserStatus }>(
      `/admin/users/${userId}/status?status=${status}`,
      'PATCH',
      options
    ),

  // Who is waiting to be let in. The queue lives in the bot's list, because
  // Telegram is the only door; approving writes the dashboard's row too.
  getAccessRequests: (options?: FetchOptions) =>
    fetchApi<AccessRequestsResponse>('/admin/access-requests', undefined, options),

  approveAccessRequest: (
    userId: number,
    features: TabFeature[],
    options?: FetchOptions
  ) =>
    fetchApiMutationWithBody<UpdateUserFeaturesResponse>(
      `/admin/access-requests/${userId}/approve`,
      'POST',
      { features },
      options
    ),

  denyAccessRequest: (userId: number, options?: FetchOptions) =>
    fetchApiMutationWithBody<{ success: boolean; user_id: number; frozen: boolean }>(
      `/admin/access-requests/${userId}/deny`,
      'POST',
      {},
      options
    ),

  // Which tabs one account may open. `null` clears the override and the
  // account goes back to whatever its role shows — which is not the same as
  // an empty array, "no tabs at all", so the two must stay distinguishable
  // all the way to the server. That is why this is a body and not a query.
  updateUserFeatures: (
    userId: number,
    features: TabFeature[] | null,
    options?: FetchOptions
  ) =>
    fetchApiMutationWithBody<UpdateUserFeaturesResponse>(
      `/admin/users/${userId}/features`,
      'PATCH',
      { features },
      options
    ),

  applyUserPreset: (userId: number, preset: string, options?: FetchOptions) =>
    fetchApiMutationWithBody<UpdateUserFeaturesResponse>(
      `/admin/users/${userId}/features`,
      'PATCH',
      { preset },
      options
    ),

  // Admin Permissions Management
  getPermissionsMatrix: (options?: FetchOptions) =>
    fetchApi<PermissionsMatrixResponse>('/admin/permissions', undefined, options),

  // Column-level: only the flags present in `changes` are sent, and only
  // those are written. Sending all three from a cached copy of the matrix
  // put the other two back to what the copy held.
  updatePermission: (
    role: UserRole,
    feature: string,
    changes: PermissionChanges,
    options?: FetchOptions
  ) => {
    const params = new URLSearchParams({ role, feature })
    if (changes.view !== undefined) params.append('can_view', String(changes.view))
    if (changes.edit !== undefined) params.append('can_edit', String(changes.edit))
    if (changes.delete !== undefined) params.append('can_delete', String(changes.delete))
    return fetchApiMutation<UpdatePermissionResponse>(
      `/admin/permissions?${params.toString()}`,
      'PATCH',
      options
    )
  },

  // Traffic Analytics
  getTrafficAnalytics: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficAnalyticsResponse>('/traffic/analytics', params, options),

  getTrafficOrganic: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficOrganicResponse>('/traffic/organic', params, options),

  getTrafficPixelOnly: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficPixelOnlyResponse>('/traffic/pixel-only', params, options),

  getTrafficFunnel: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficFunnelResponse>('/traffic/funnel', params, options),

  getTrafficTrend: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficTrendResponse>('/traffic/trend', params, options),

  getTrafficTransactions: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficTransactionsResponse>('/traffic/transactions', params, options),

  getTrafficROAS: (params: string, options?: FetchOptions) =>
    fetchApi<TrafficROASResponse>('/traffic/roas', params, options),

  getTrafficUtmCampaigns: (params: string, options?: FetchOptions) =>
    fetchApi<UtmCampaignsResponse>('/traffic/utm-campaigns', params, options),

  createExpense: (data: CreateExpenseRequest, options?: FetchOptions) =>
    fetchApiMutationWithBody<CreateExpenseResponse>('/expenses', 'POST', data, options),

  deleteExpense: (id: number, options?: FetchOptions) =>
    fetchApiMutation<DeleteExpenseResponse>(`/expenses/${id}`, 'DELETE', options),

  // Reports
  getReportSummary: (params: string, options?: FetchOptions) =>
    fetchApi<ReportSummaryResponse>('/reports/summary', params, options),

  getReportTopProducts: (params: string, options?: FetchOptions) =>
    fetchApi<ReportTopProductsResponse>('/reports/top-products', params, options),

  getReportAllProducts: (params: string, options?: FetchOptions) =>
    fetchApi<ReportTopProductsResponse>('/reports/all-products', params, options),

  getMarketingReport: (params: string, options?: FetchOptions) =>
    fetchApi<import('../types/api').MarketingReportResponse>(
      '/reports/marketing-summary',
      params,
      options
    ),

  // Product Intelligence
  getBasketSummary: (params: string, options?: FetchOptions) =>
    fetchApi<BasketSummaryResponse>('/products/intel/summary', params, options),

  getProductPairs: (params: string, options?: FetchOptions) =>
    fetchApi<ProductPair[]>('/products/intel/pairs', params, options),

  getBasketDistribution: (params: string, options?: FetchOptions) =>
    fetchApi<BasketBucket[]>('/products/intel/basket-distribution', params, options),

  getCategoryCombos: (params: string, options?: FetchOptions) =>
    fetchApi<CategoryCombo[]>('/products/intel/category-combos', params, options),

  getBrandAffinity: (params: string, options?: FetchOptions) =>
    fetchApi<BrandAffinityPair[]>('/products/intel/brand-affinity', params, options),

  getProductMomentum: (params: string, options?: FetchOptions) =>
    fetchApi<ProductMomentumResponse>('/products/intel/momentum', params, options),

  // Margin Analysis
  getMarginOverview: (params: string, options?: FetchOptions) =>
    fetchApi<MarginOverviewResponse>('/margin/overview', params, options),

  getMarginByBrand: (params: string, options?: FetchOptions) =>
    fetchApi<MarginByBrandItem[]>('/margin/by-brand', params, options),

  getMarginByCategory: (params: string, options?: FetchOptions) =>
    fetchApi<MarginByCategoryItem[]>('/margin/by-category', params, options),

  getMarginTrend: (params: string, options?: FetchOptions) =>
    fetchApi<MarginTrendItem[]>('/margin/trend', params, options),

  getMarginBrandCategory: (params: string, options?: FetchOptions) =>
    fetchApi<MarginBrandCategoryItem[]>('/margin/brand-category', params, options),

  getMarginAlerts: (params: string, options?: FetchOptions) =>
    fetchApi<MarginAlertItem[]>('/margin/alerts', params, options),

  // The margin of everything in stock — admins only (web/routes/api/stock_margin.py)
  getStockMargin: (options?: FetchOptions) =>
    fetchApi<StockMarginResponse>('/stock-margin', undefined, options),

  // Revenue to remainder, month by month — admins only (web/routes/api/financial.py)
  getFinancialOverview: (months: number, options?: FetchOptions) =>
    fetchApi<FinancialOverviewResponse>('/financial/overview', `months=${months}`, options),

  // Telegram bot activity (admin)
  getTgBotActivity: (days: number, options?: FetchOptions) =>
    fetchApi<TgBotActivityResponse>('/tg-bot/activity', `days=${days}`, options),

  // SMS campaigns
  getSmsSegments: (params: string, options?: FetchOptions) =>
    fetchApi<SmsSegmentsResponse>('/customers/sms-segments', params, options),

  getSmsCampaigns: (options?: FetchOptions) =>
    fetchApi<SmsCampaignsResponse>('/customers/sms-campaigns', undefined, options),

  /** How far a send has got, polled by the send dialog while it runs. */
  getSmsSendProgress: (campaign: string, options?: FetchOptions) =>
    fetchApi<SmsSendProgress>(
      `/customers/sms-campaigns/${encodeURIComponent(campaign)}/send-progress`,
      undefined,
      options,
    ),

  getSmsCampaignResults: (
    campaign: string, windowDays: number, deliveredOnly = false,
    options?: FetchOptions,
  ) =>
    fetchApi<SmsCampaignResultsResponse>(
      `/customers/sms-campaigns/${encodeURIComponent(campaign)}/results`,
      `window_days=${windowDays}&delivered_only=${deliveredOnly}`,
      options,
    ),

  markSmsCampaignSent: (campaign: string, sentAt?: string) =>
    fetchApiMutation<{ campaign: string; sentAt: string | null }>(
      `/customers/sms-campaigns/${encodeURIComponent(campaign)}/sent`
        + (sentAt ? `?sent_at=${encodeURIComponent(sentAt)}` : ''),
      'POST',
    ),

  // `confirmCampaign` is the name as the person typed it back. The server
  // checks it too and refuses a send that does not carry it, so the one
  // deliberate act this asks for cannot be skipped by a stale tab or a replay.
  sendSmsCampaign: (
    campaign: string, text: string, confirmCampaign: string,
    channel: SmsChannel = 'sms', viber?: SmsViberOptions,
  ) =>
    fetchApiMutation<SmsSendResult>(
      `/customers/sms-campaigns/${encodeURIComponent(campaign)}/send`
        + `?text=${encodeURIComponent(text)}`
        + `&confirm_campaign=${encodeURIComponent(confirmCampaign)}`
        + `&${channelParams(channel, viber)}`,
      'POST',
      // Thousands of recipients take minutes at the gateway. On the default
      // 10s the request aborted while the send carried on server-side, and
      // the failure on screen invited a second press — which sent the roster
      // twice.
      { timeout: 10 * 60 * 1000 },
    ),

  // The rest of a send that broke off: only the targets never handed to the
  // gateway, with the campaign's own text. Same long wait as the send.
  sendRestOfSmsCampaign: (campaign: string, confirmCampaign: string) =>
    fetchApiMutation<SmsSendResult>(
      `/customers/sms-campaigns/${encodeURIComponent(campaign)}/send-rest`
        + `?confirm_campaign=${encodeURIComponent(confirmCampaign)}`,
      'POST',
      { timeout: 10 * 60 * 1000 },
    ),

  sendTestSms: (
    phone: string, text: string,
    channel: SmsChannel = 'sms', viber?: SmsViberOptions,
  ) =>
    fetchApiMutation<SmsTestSendResult>(
      '/customers/sms/test-send'
        + `?phone=${encodeURIComponent(phone)}&text=${encodeURIComponent(text)}`
        + `&${channelParams(channel, viber)}`,
      'POST',
    ),

  // The balance is asked of the gateway only when wanted: everything else
  // reading the channels is reading configuration.
  getSmsChannels: (includeBalance = false, options?: FetchOptions) =>
    fetchApi<SmsChannelsResponse>(
      '/customers/sms/channels',
      includeBalance ? 'include_balance=true' : undefined,
      options,
    ),

  getSmsAudiencePresets: (options?: FetchOptions) =>
    fetchApi<SmsAudiencePresetsResponse>(
      '/customers/sms-audience-presets', undefined, options,
    ),

  saveSmsAudiencePreset: (name: string, criteria: unknown) =>
    fetchApiMutationWithBody<SmsAudiencePreset>(
      `/customers/sms-audience-presets/${encodeURIComponent(name)}`,
      'PUT',
      criteria,
    ),

  deleteSmsAudiencePreset: (name: string) =>
    fetchApiMutation<{ deleted: string }>(
      `/customers/sms-audience-presets/${encodeURIComponent(name)}`,
      'DELETE',
    ),

  // Freezing the roster. The audience travels as query parameters, the same
  // ones the preview and the CSV use, so what is frozen is exactly what was
  // on screen.
  createSmsCampaign: (params: string) =>
    fetchApiMutation<SmsCreateCampaignResponse>(
      `/customers/sms-campaigns?${params}`,
      'POST',
      // Freezing walks the whole roster; on a large audience that is seconds,
      // not milliseconds.
      { timeout: 120 * 1000 },
    ),

  // Promotions calendar. Every write is a new version of the promotion on
  // the server; nothing here edits one in place. A refusal is a 400 whose
  // `detail` names the field ("name: …"), carried by `ApiError.message`.
  getPromotions: (
    window: { from?: string; to?: string; includeCancelled?: boolean } = {},
    options?: FetchOptions,
  ) => {
    const params = new URLSearchParams()
    if (window.from) params.set('from', window.from)
    if (window.to) params.set('to', window.to)
    if (window.includeCancelled) params.set('include_cancelled', 'true')
    const query = params.toString()
    return fetchApi<PromotionsResponse>('/promotions', query || undefined, options)
  },

  getPromotionVersions: (id: number, options?: FetchOptions) =>
    fetchApi<PromotionVersionsResponse>(`/promotions/${id}/versions`, undefined, options),

  createPromotion: (body: PromotionIn) =>
    fetchApiMutationWithBody<Promotion>('/promotions', 'POST', body),

  updatePromotion: (id: number, body: PromotionIn) =>
    fetchApiMutationWithBody<Promotion>(`/promotions/${id}`, 'PUT', body),

  cancelPromotion: (id: number) =>
    fetchApiMutation<Promotion>(`/promotions/${id}/cancel`, 'POST'),

  restorePromotion: (id: number) =>
    fetchApiMutation<Promotion>(`/promotions/${id}/restore`, 'POST'),

  // «Верно» on a promotion the server made from an SMS send: 409 when there
  // is nothing to confirm (already confirmed, cancelled).
  confirmPromotion: (id: number) =>
    fetchApiMutation<Promotion>(`/promotions/${id}/confirm`, 'POST'),
}

/**
 * Serialise the channel choice and its Viber extras.
 *
 * The button fields are dropped unless the send is actually hybrid — sending
 * them on an SMS-only call would have the server reject a button that was
 * never going to be rendered.
 */
function channelParams(channel: SmsChannel, viber?: SmsViberOptions): string {
  const p = new URLSearchParams({ channel })
  if (channel === 'viber_sms' && viber) {
    if (viber.viberText) p.set('viber_text', viber.viberText)
    if (viber.buttonCaption) p.set('button_caption', viber.buttonCaption)
    if (viber.buttonUrl) p.set('button_url', viber.buttonUrl)
  }
  return p.toString()
}

// ─── Type Exports ────────────────────────────────────────────────────────────

export type { FetchOptions }
