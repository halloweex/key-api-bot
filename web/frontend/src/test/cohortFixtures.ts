/**
 * Invented customer cohorts: eight months of 2024, as the server answers them
 * on a day of August (`core/cohorts.py`). Typed by hand are each cohort's
 * customers, how many of them came back month by month, and an average check;
 * every share, average and total is computed from those by the server's rules.
 * Shared by the cohort tab's stories and its tests.
 *
 * A row ends with the month still running, so its last figure is low: July's
 * M1 is the lowest on the page and counts for nothing. January is the one
 * cohort whose six months are all over.
 */
import type {
  AtRiskResponse,
  CohortInsights,
  CohortLTVResponse,
  EnhancedCohortData,
  EnhancedCohortRetentionResponse,
} from '../types/api'

interface Typed {
  month: string
  /** M0 (the cohort itself), M1, … through the month still running. */
  bought: number[]
  firstCheck: number
  laterCheck: number
}

// Oldest first.
const TYPED: Typed[] = [
  { month: '2024-01', bought: [200, 50, 40, 36, 32, 28, 26], firstCheck: 600, laterCheck: 500 },
  { month: '2024-02', bought: [250, 70, 50, 45, 42, 38, 5], firstCheck: 640, laterCheck: 520 },
  { month: '2024-03', bought: [300, 66, 57, 51, 48, 12], firstCheck: 580, laterCheck: 560 },
  { month: '2024-04', bought: [240, 60, 48, 43, 6], firstCheck: 620, laterCheck: 480 },
  { month: '2024-05', bought: [260, 52, 47, 9], firstCheck: 600, laterCheck: 540 },
  { month: '2024-06', bought: [220, 33, 6], firstCheck: 560, laterCheck: 500 },
  { month: '2024-07', bought: [280, 14], firstCheck: 610, laterCheck: 520 },
  { month: '2024-08', bought: [90], firstCheck: 590, laterCheck: 500 },
]

const HORIZON = 6
const MONTHS = Array.from({ length: HORIZON + 1 }, (_, m) => m)

const share = (part: number, whole: number) => Math.round((1000 * part) / whole) / 10
const money = (t: Typed) => t.bought.map((n, m) => n * (m === 0 ? t.firstCheck : t.laterCheck))
/** The month running in August: 7 for January's cohort, past the horizon. */
const running = (t: Typed) => TYPED.length - 1 - TYPED.indexOf(t)

const COHORTS: EnhancedCohortData[] = TYPED.map((t) => {
  const revenue = money(t)
  return {
    month: t.month,
    size: t.bought[0],
    partialMonth: running(t) <= HORIZON ? running(t) : null,
    retention: MONTHS.map((m) => (m in t.bought ? share(t.bought[m], t.bought[0]) : null)),
    revenueRetention: MONTHS.map((m) => (m in revenue ? share(revenue[m], revenue[0]) : null)),
    revenue: MONTHS.map((m) => revenue[m] ?? null),
  }
})

/** By month, weighted by size, over the cohorts for which it is over. */
function average(of: 'retention' | 'revenueRetention'): Record<number, number> {
  return Object.fromEntries(MONTHS.map((m) => {
    const over = COHORTS.filter((c) => c.partialMonth === null || m < c.partialMonth)
    const people = over.reduce((sum, c) => sum + c.size, 0)
    return [m, Math.round((10 * over.reduce((sum, c) => sum + (c[of][m] ?? 0) * c.size, 0)) / people) / 10]
  }))
}

// What the server's rules say of these cohorts.
const INSIGHTS: CohortInsights = {
  retentionTrend: { recentM1: 20.1, olderM1: 24.8, delta: -4.7, direction: 'declining' },
  cohortQualityTrend: {
    bestCohort: { month: '2024-02', score: 24 },
    worstCohort: { month: '2024-03', score: 20 },
    latestScore: 22.2,
    avgScore: 22.1,
  },
  revenueImpact: { bestM1: 28, potentialExtraCustomers: 81, potentialExtraRevenue: 41_819.47, monthlyPotential: 6_969.91 },
  decayAnalysis: {
    halfLifeMonth: null,
    stabilizationMonth: 3,
    stabilizationRetention: 17.7,
    terminalMonth: 6,
    terminalRetention: 13,
    m1ToM3Drop: 4.8,
  },
}

export const COHORT_RETENTION: EnhancedCohortRetentionResponse = {
  cohorts: [...COHORTS].reverse(),
  retentionMonths: HORIZON,
  summary: {
    totalCohorts: COHORTS.length,
    totalCustomers: COHORTS.reduce((sum, c) => sum + c.size, 0),
    avgCustomerRetention: average('retention'),
    avgRevenueRetention: average('revenueRetention'),
    totalRevenue: COHORTS.reduce((sum, c) => sum + (c.revenue[0] ?? 0), 0),
  },
  insights: INSIGHTS,
}

/** The answer of the lifetime-value tab for M0 … M`horizon`: a line as long as
 *  the cohort has lived, a figure over those that have lived all of it. */
export function cohortLtv(horizon: number): CohortLTVResponse {
  const lived = TYPED.map((t) => {
    let sum = 0
    return {
      month: t.month,
      customers: t.bought[0],
      cumulative: money(t).slice(0, Math.min(running(t), horizon + 1)).map((r) => (sum += r)),
    }
  })
  const longest = Math.max(...lived.map((c) => c.cumulative.length))
  const compared = lived.filter((c) => c.cumulative.length === longest)
  const perCustomer = (c: (typeof lived)[number]) => c.cumulative[longest - 1] / c.customers
  const best = compared.length > 1 ? compared.reduce((a, b) => (perCustomer(b) > perCustomer(a) ? b : a)) : null
  const people = compared.reduce((sum, c) => sum + c.customers, 0)
  return {
    cohorts: lived.map((c) => ({
      month: c.month,
      customerCount: c.customers,
      cumulativeRevenue: c.cumulative,
      avgLTV: c.cumulative.length > 0 ? c.cumulative[c.cumulative.length - 1] / c.customers : null,
    })).reverse(),
    summary: {
      avgLTV: compared.reduce((sum, c) => sum + c.cumulative[longest - 1], 0) / people,
      throughMonth: longest - 1,
      cohortsCompared: compared.length,
      bestCohort: best && best.month,
      bestCohortLTV: best && perCustomer(best),
    },
  }
}

// Cohort, its customers; at risk (91–180 days silent): how many, what they
// brought, their orders; lost (over 180): how many, what they brought.
const RISK: [string, number, number, number, number, number, number][] = [
  ['2024-08', 90, 0, 0, 0, 0, 0],
  ['2024-07', 280, 0, 0, 0, 0, 0],
  ['2024-06', 220, 0, 0, 0, 0, 0],
  ['2024-05', 260, 96, 62_400, 108, 0, 0],
  ['2024-04', 240, 150, 105_000, 172, 0, 0],
  ['2024-03', 300, 174, 130_500, 209, 0, 0],
  ['2024-02', 250, 40, 34_000, 56, 105, 73_500],
  ['2024-01', 200, 14, 14_700, 24, 116, 81_200],
]

export const AT_RISK: AtRiskResponse = (() => {
  const sum = (column: 1 | 2 | 5) => RISK.reduce((acc, r) => acc + r[column], 0)
  return {
    cohorts: RISK.map(([cohort, customers, atRisk, atRiskRevenue, orders, lost, lostRevenue]) => ({
      cohort,
      totalCustomers: customers,
      atRiskCount: atRisk,
      atRiskPct: share(atRisk, customers),
      atRiskRevenue,
      avgOrdersAtRisk: atRisk > 0 ? Math.round((10 * orders) / atRisk) / 10 : 0,
      churnedCount: lost,
      churnedPct: share(lost, customers),
      churnedRevenue: lostRevenue,
    })),
    daysThreshold: 90,
    churnDaysThreshold: 180,
    summary: {
      totalAtRisk: sum(2),
      totalCustomers: sum(1),
      overallAtRiskPct: share(sum(2), sum(1)),
      totalChurned: sum(5),
      churnPct: share(sum(5), sum(1)),
    },
  }
})()
