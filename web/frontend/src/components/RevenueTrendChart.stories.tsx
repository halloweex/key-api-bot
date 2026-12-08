import type { Meta, StoryObj } from '@storybook/react-vite'
import { useEffect, useState, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RevenueTrendChart } from './RevenueTrendChart'
import { queryKeys } from '../hooks/useApi'
import { authQueryKey } from '../hooks/useAuth'
import { useFilterStore, useQueryParams } from '../store/filterStore'
import { kyivToday } from '../utils/smsDates'
import type { Period } from '../types/filters'
import type { RevenueCustomerSplitResponse, RevenueTrendResponse } from '../types/api'

/**
 * The dashboard's revenue chart and its toggle «Постоянные и новые» (the
 * owner's variant A): off, the chart as it always was; on, each sold day's bar
 * split into returning customers (below) and new ones (on top), with the
 * period's returning share in the header against the same dates a year
 * earlier. The forecast bars and last year's line are never split.
 *
 * Illustrative numbers in November 2026's proportions — ₴45–150K a day,
 * returning 45–90 % of a day — not production's, laid over this month as on
 * its 18th: the days after it are forecast. The chart reads its data itself,
 * so the stories seed the cache under the keys its hooks ask for.
 */

const SPLIT_KEY = 'ks_trend_customer_split'
const PHONE = { viewport: { value: 'mobile2', isRotated: false } }

const TODAY = kyivToday()
const [YEAR, MONTH] = TODAY.split('-').map(Number)
// The month as on the evening of its 18th, the day of the owner's mockup,
// whatever today is: 18 days sold, the rest forecast.
const DAY = 18
const DAYS_IN_MONTH = new Date(YEAR, MONTH, 0).getDate()
const pad = (n: number) => String(n).padStart(2, '0')
const DAYS = Array.from({ length: DAYS_IN_MONTH }, (_, i) => i + 1)

const sold = (d: number) => Math.round(60_000 + 55_000 * Math.abs(Math.sin(d * 1.7)))
const returningShare = (d: number) => 0.67 + 0.2 * Math.sin(d * 2.3)
const lastYear = (d: number) =>
  Math.round(70_000 + 60_000 * Math.abs(Math.cos(d * 1.3)) + (d >= 27 && d <= 29 ? 420_000 : 0))
const predicted = (d: number) => Math.round(100_000 + 20_000 * Math.sin(d))
// Today so far, a little under half of a day.
const revenueOn = (d: number) => (d < DAY ? sold(d) : d === DAY ? Math.round(sold(d) * 0.45) : 0)

const SOLD = DAYS.filter((d) => d <= DAY)
const MONTH_TREND: RevenueTrendResponse = {
  labels: DAYS.map((d) => `${pad(d)}.${pad(MONTH)}`),
  revenue: DAYS.map(revenueOn),
  orders: DAYS.map((d) => Math.round(revenueOn(d) / 2_200)),
  measure: 'revenue',
  comparison: {
    labels: DAYS.map((d) => `${pad(d)}.${pad(MONTH)}`),
    revenue: DAYS.map(lastYear),
    orders: [],
    totals: {
      current: SOLD.reduce((s, d) => s + revenueOn(d), 0),
      previous: SOLD.reduce((s, d) => s + lastYear(d), 0),
      growth_percent: 4.2,
    },
  },
  forecast: {
    actual_to_date: SOLD.reduce((s, d) => s + revenueOn(d), 0),
    predicted_remaining: DAYS.filter((d) => d >= DAY).reduce((s, d) => s + predicted(d), 0),
    predicted_total: SOLD.reduce((s, d) => s + revenueOn(d), 0)
      + DAYS.filter((d) => d >= DAY).reduce((s, d) => s + predicted(d), 0),
    daily_predictions: DAYS.filter((d) => d >= DAY).map((d) => ({
      date: `${YEAR}-${pad(MONTH)}-${pad(d)}`, predicted_revenue: predicted(d),
      model_mae: 0, model_mape: 0,
    })),
    model_metrics: { mae: 0, mape: 0 },
    last_trained: TODAY,
    month_start: `${YEAR}-${pad(MONTH)}-01`,
    month_end: `${YEAR}-${pad(MONTH)}-${pad(DAYS_IN_MONTH)}`,
  },
}

function splitOf(points: Array<{ date: string; total: number; share: number }>,
                 granularity: 'daily' | 'monthly', previous: number | null): RevenueCustomerSplitResponse {
  const parts = points.map(({ date, total, share }) => {
    const returning = Math.round(total * share)
    return { date, returning, new: total - returning }
  })
  const returning = parts.reduce((s, p) => s + p.returning, 0)
  const fresh = parts.reduce((s, p) => s + p.new, 0)
  return {
    granularity,
    start_date: granularity === 'daily' ? `${YEAR}-${pad(MONTH)}-01` : '2023-12-02',
    end_date: granularity === 'daily' ? `${YEAR}-${pad(MONTH)}-${pad(DAY)}` : TODAY,
    points: parts,
    returning_total: returning,
    new_total: fresh,
    returning_share: returning + fresh > 0 ? returning / (returning + fresh) : null,
    previous_returning_share: previous,
    previous_period: null,
    measure: 'revenue',
  }
}

const MONTH_SPLIT = splitOf(
  SOLD.map((d) => ({ date: `${YEAR}-${pad(MONTH)}-${pad(d)}`, total: revenueOn(d), share: returningShare(d) })),
  'daily', 0.69)

// The whole history by month, from December 2023 to this month.
const MONTHS = Array.from(
  { length: (YEAR - 2023) * 12 + MONTH - 11 },
  (_, i) => `${pad(((11 + i) % 12) + 1)}.${2023 + Math.floor((11 + i) / 12)}`,
)
const monthly = (i: number) => Math.round(1_400_000 + 2_200_000 * (i / MONTHS.length) + 400_000 * Math.sin(i))
const ALL_TIME_TREND: RevenueTrendResponse = {
  labels: MONTHS,
  revenue: MONTHS.map((_, i) => monthly(i)),
  orders: MONTHS.map((_, i) => Math.round(monthly(i) / 2_200)),
  measure: 'revenue',
  granularity: 'monthly',
}
// Returning grows as the shop's base does: under half the first winter,
// about seven in ten this year.
const ALL_TIME_SPLIT = splitOf(
  MONTHS.map((date, i) => ({ date, total: monthly(i), share: 0.4 + 0.32 * (i / MONTHS.length) })),
  'monthly', null)

type SplitState = 'off' | 'loaded' | 'loading' | 'failed'

/** The filter store, the toggle's remembered choice and the API's answers,
 *  set before the chart's first render; the split's request, where a story
 *  leaves it to the network, held pending or answered 503. */
function Harness({ period, split, trend, answer, children }: {
  period: Period
  split: SplitState
  trend: RevenueTrendResponse
  answer: RevenueCustomerSplitResponse
  children: ReactNode
}) {
  const [restore] = useState(() => {
    useFilterStore.setState({
      period, startDate: null, endDate: null, salesType: 'retail',
      sourceId: null, categoryId: null, brand: null, promocode: null,
    })
    try {
      if (split === 'off') localStorage.removeItem(SPLIT_KEY)
      else localStorage.setItem(SPLIT_KEY, '1')
    } catch {
      // The story still renders; the toggle just starts off.
    }
    if (split !== 'loading' && split !== 'failed') return () => {}
    const realFetch = window.fetch
    window.fetch = (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
      if (!url.includes('/revenue/customer-split')) return realFetch(input, init)
      if (split === 'loading') return new Promise<Response>(() => {})
      return Promise.resolve(new Response(
        JSON.stringify({ error: 'Service Unavailable', surface: 'dashboard' }),
        { status: 503, headers: { 'Content-Type': 'application/json' } }))
    }
    return () => { window.fetch = realFetch }
  })
  useEffect(() => restore, [restore])
  return <Seeded period={period} split={split} trend={trend} answer={answer}>{children}</Seeded>
}

function Seeded({ period, split, trend, answer, children }: {
  period: Period
  split: SplitState
  trend: RevenueTrendResponse
  answer: RevenueCustomerSplitResponse
  children: ReactNode
}) {
  const queryParams = useQueryParams()
  const [client] = useState(() => {
    const c = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const monthlyParams = period === 'all_time' ? `${queryParams}&granularity=monthly` : queryParams
    const wantsForecast = period === 'month' || period === 'week'
    c.setQueryData([...queryKeys.revenueTrend(queryParams), 'year_ago', wantsForecast], trend)
    if (split === 'loaded') c.setQueryData(queryKeys.revenueCustomerSplit(monthlyParams), answer)
    c.setQueryData(queryKeys.revenueForecast('retail'), {})
    c.setQueryData(authQueryKey, null)
    return c
  })
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>
}

function Scene({ period = 'month', split }: { period?: Period; split: SplitState }) {
  const byMonth = period === 'all_time'
  return (
    <Harness
      period={period}
      split={split}
      trend={byMonth ? ALL_TIME_TREND : MONTH_TREND}
      answer={byMonth ? ALL_TIME_SPLIT : MONTH_SPLIT}
    >
      <RevenueTrendChart />
    </Harness>
  )
}

const meta = {
  title: 'Charts/RevenueTrendChart',
  component: Scene,
} satisfies Meta<typeof Scene>

export default meta
type StoryT = StoryObj<typeof meta>

/** The toggle off, which is where every viewer starts: the chart as it was. */
export const Whole: StoryT = { args: { split: 'off' } }

/** On: the sold days split, returning (blue) under new (orange); the
 *  forecast and last year's line as they were; the share in the header. */
export const ReturningAndNew: StoryT = { args: { split: 'loaded' } }

/** The same on a phone. */
export const ReturningAndNewOnAPhone: StoryT = { args: { split: 'loaded' }, globals: PHONE }

/** On, while the split is asked for: the bars stay whole, nothing blinks. */
export const WhileTheSplitLoads: StoryT = { args: { split: 'loading' } }

/** On, and the split could not be read: the bars stay whole, a line says so. */
export const WhenTheSplitFails: StoryT = { args: { split: 'failed' } }

/** The whole history, by month: split the same way, no year ago beside it. */
export const ByMonth: StoryT = { args: { split: 'loaded', period: 'all_time' } }
