import type { RevenueCustomerSplitResponse } from '../types/api'
import type { ChartDataPoint } from './revenueTrendTypes'

// ─── The toggle «Постоянные и новые» on the revenue chart ───────────────────
//
// `/api/revenue/customer-split` answers the sold days only, keyed by their ISO
// date (by month, by the trend's own `MM.YYYY`), and on each one returning +
// new is the trend's revenue. These lay that answer over the chart's points.

/** A split point's key as the trend labels the same point: `dd.mm` for an ISO
 *  day, a month's `MM.YYYY` as it stands. */
export function splitPointLabel(date: string, monthly: boolean): string {
  return monthly ? date : `${date.slice(8, 10)}.${date.slice(5, 7)}`
}

/**
 * The chart's points with every sold one split into returning and new
 * customers' money. Points and split points are both in date order, so they
 * are walked side by side: a `dd.mm` repeats in a range of over a year and is
 * still matched to its own day. A sold day the split does not hold — one the
 * trend saw sell after the split was read — is drawn whole (`unsplitRevenue`)
 * rather than as a gap. Forecast days, and days that sold nothing, are left as
 * they are: the forecast is never split.
 */
export function withCustomerSplit(
  points: ChartDataPoint[],
  split: RevenueCustomerSplitResponse,
  monthly: boolean,
): ChartDataPoint[] {
  const out = points.map((p) => ({ ...p, returningRevenue: 0, newRevenue: 0, unsplitRevenue: 0 }))
  const splitMonthly = split.granularity === 'monthly'
  let from = 0
  if (splitMonthly === monthly) {
    for (const s of split.points) {
      const label = splitPointLabel(s.date, splitMonthly)
      let at = from
      while (at < out.length && out[at].date !== label) at++
      if (at === out.length) continue
      from = at + 1
      if (out[at].revenue > 0) {
        out[at].returningRevenue = s.returning
        out[at].newRevenue = s.new
      }
    }
  }
  for (const p of out) {
    if (p.revenue > 0 && !p.returningRevenue && !p.newRevenue) p.unsplitRevenue = p.revenue
  }
  return out
}

/** Whether any sold point is drawn whole for want of its split. */
export function hasUnsplitDays(points: ChartDataPoint[]): boolean {
  return points.some((p) => (p.unsplitRevenue ?? 0) > 0)
}
